# -*- coding: utf-8 -*-
"""精修 provider 链：本地优先、按 scope 路由、可重试/熔断。

设计约束：
- 配置驱动，JSON + ${ENV} 替换；缺 env 只禁用该 provider，不抛异常。
- 敏感 scope（默认 private/health/finance）只允许 kind=local；cloud 必须显式
  在 allowed_scopes 列出 scope 才可用，否则跳过且不算失败。
- 每 provider 独立 timeout/max_attempts；超时/连接/429/5xx 可重试，其余 4xx 不重试。
- validator 失败视为内容失败：同 provider 重试 1 次后降级。
- 连续失败到阈值进入 cooldown；冷却期跳过，过期后允许探测。
- 全失败抛 RefineError，只带 provider 名/次数/错误码，绝不带 prompt 或密钥。
- 默认 HTTP 走 OpenAI 兼容 /chat/completions；测试注入 caller，禁止联网。
"""
from __future__ import annotations

import json
import os
import re
import socket
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field, replace
from pathlib import Path

DEFAULT_SENSITIVE = frozenset({"private", "health", "finance"})
KINDS = frozenset({"local", "cloud", "fake"})
_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_RETRYABLE_STATUS = frozenset({408, 425, 429})


class RefineError(Exception):
    """全部 provider 失败；attempts 为逐 provider 记录，不含正文。"""

    def __init__(self, attempts: list[dict]):
        self.attempts = attempts
        tried = [a for a in attempts if a.get("attempts")]
        detail = ",".join(f"{a['name']}:{a.get('last_code') or 'UNKNOWN'}" for a in tried)
        super().__init__(f"all refine providers failed ({detail or 'no eligible provider'})")


class ConfigError(Exception):
    """配置文件本身不可用（读不到/非法 JSON/缺 providers）。"""


class BudgetExceeded(Exception):
    """预算回调抛出此异常表示拒绝本次调用。"""


class ProviderTimeout(Exception):
    pass


class ProviderConnection(Exception):
    pass


class ProviderHTTPError(Exception):
    def __init__(self, status: int):
        self.status = status
        super().__init__(f"HTTP {status}")


class ProviderError(Exception):
    def __init__(self, code: str, retryable: bool = False):
        self.code = code
        self.retryable = retryable
        super().__init__(code)


@dataclass(frozen=True)
class ProviderConfig:
    name: str
    kind: str
    base_url: str = ""
    model: str = ""
    priority: int = 100
    api_key_env: str = ""
    timeout_s: float = 120.0
    max_attempts: int = 2
    cooldown_s: float = 300.0
    allowed_scopes: tuple[str, ...] = ()
    enabled: bool = True
    disabled_reason: str = ""


def _expand(value, env: dict, missing: set):
    if isinstance(value, str):
        def rep(m):
            key = m.group(1)
            if key in env and env[key] != "":
                return str(env[key])
            missing.add(key)
            return m.group(0)
        return _ENV_RE.sub(rep, value)
    if isinstance(value, list):
        return [_expand(v, env, missing) for v in value]
    if isinstance(value, dict):
        return {k: _expand(v, env, missing) for k, v in value.items()}
    return value


def _num(value, default, *, lo, hi):
    try:
        n = float(value)
    except (TypeError, ValueError):
        return default
    if n < lo:
        return lo
    if n > hi:
        return hi
    return n


def _parse(data: dict, env: dict) -> tuple[list[ProviderConfig], dict]:
    if not isinstance(data, dict) or not isinstance(data.get("providers"), list):
        raise ConfigError("config must be an object with a providers array")
    providers: list[ProviderConfig] = []
    for i, raw in enumerate(data["providers"]):
        if not isinstance(raw, dict):
            continue
        missing: set[str] = set()
        item = _expand(raw, env, missing)
        name = str(item.get("name") or f"provider-{i + 1}").strip()
        kind = str(item.get("kind") or "").strip()
        reason = ""
        if kind not in KINDS:
            reason = f"invalid kind: {kind or '(empty)'}"
        elif missing:
            reason = "missing env: " + ",".join(sorted(missing))
        api_key_env = str(item.get("api_key_env") or "").strip()
        if not reason and api_key_env and api_key_env not in env:
            reason = f"missing env: {api_key_env}"
        scopes = item.get("allowed_scopes") or []
        if not isinstance(scopes, list):
            scopes = []
        providers.append(ProviderConfig(
            name=name,
            kind=kind,
            base_url=str(item.get("base_url") or ""),
            model=str(item.get("model") or ""),
            priority=int(_num(item.get("priority", 100), 100, lo=-10_000, hi=10_000)),
            api_key_env=api_key_env,
            timeout_s=_num(item.get("timeout_s", 120), 120.0, lo=0.1, hi=3600),
            max_attempts=int(_num(item.get("max_attempts", 2), 2, lo=1, hi=5)),
            cooldown_s=_num(item.get("cooldown_s", 300), 300.0, lo=0, hi=86_400),
            allowed_scopes=tuple(str(s).strip().lower() for s in scopes if str(s).strip()),
            enabled=bool(item.get("enabled", True)) and not reason,
            disabled_reason=reason,
        ))
    settings = {
        "failure_threshold": int(_num(data.get("failure_threshold", 3), 3, lo=1, hi=20)),
        "sensitive_scopes": data.get("sensitive_scopes"),
    }
    return providers, settings


def load_config(path: str | Path, env: dict | None = None) -> tuple[list[ProviderConfig], dict]:
    """读 JSON 配置；文件问题抛 ConfigError，provider 问题只禁用。"""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as e:
        raise ConfigError(f"cannot read config: {e.__class__.__name__}") from None
    try:
        data = json.loads(text)
    except json.JSONDecodeError as e:
        raise ConfigError(f"invalid config JSON at line {e.lineno}") from None
    return _parse(data, dict(os.environ if env is None else env))


class HttpCaller:
    """OpenAI 兼容 /chat/completions；错误不带响应正文与密钥。"""

    def __init__(self, env: dict | None = None):
        self._env = dict(os.environ if env is None else env)

    def __call__(self, provider: ProviderConfig, prompt: str, timeout_s: float):
        key = self._env.get(provider.api_key_env) if provider.api_key_env else None
        if provider.api_key_env and not key:
            raise ProviderError("MISSING_KEY", retryable=False)
        url = (provider.base_url or "").rstrip("/") + "/chat/completions"
        body = json.dumps({
            "model": provider.model,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0,
            "stream": False,
        }).encode("utf-8")
        req = urllib.request.Request(url, data=body, method="POST")
        req.add_header("Content-Type", "application/json")
        if key:
            req.add_header("Authorization", f"Bearer {key}")
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            raise ProviderHTTPError(e.code) from None
        except urllib.error.URLError as e:
            if isinstance(getattr(e, "reason", None), (TimeoutError, socket.timeout)):
                raise ProviderTimeout() from None
            raise ProviderConnection() from None
        except (TimeoutError, socket.timeout):
            raise ProviderTimeout() from None
        try:
            text = payload["choices"][0]["message"]["content"]
            usage = payload.get("usage") or {}
        except (KeyError, IndexError, TypeError):
            raise ProviderError("BAD_RESPONSE", retryable=False) from None
        if not isinstance(text, str) or not text.strip():
            raise ProviderError("EMPTY_RESPONSE", retryable=True)
        return text, usage


class RefineRouter:
    """按 priority 依次尝试；敏感 scope 只用 local。"""

    def __init__(self, providers: list[ProviderConfig], *, caller=None,
                 now_fn=time.monotonic, failure_threshold: int = 3,
                 sensitive_scopes=DEFAULT_SENSITIVE, charge=None):
        self._providers = sorted(
            [p for p in providers if isinstance(p, ProviderConfig)],
            key=lambda p: (p.priority, p.name))
        self._caller = caller or HttpCaller()
        self._now = now_fn
        self._threshold = max(1, int(failure_threshold))
        self._sensitive = frozenset(s.lower() for s in sensitive_scopes)
        self._charge = charge
        self._failures: dict[str, int] = {}
        self._cooldown_until: dict[str, float] = {}

    # ---------- 配置入口 ----------
    @classmethod
    def from_config(cls, path, *, env=None, caller=None, now_fn=None, charge=None):
        providers, settings = load_config(path, env)
        sensitive = settings.get("sensitive_scopes")
        return cls(
            providers,
            caller=caller,
            now_fn=now_fn or time.monotonic,
            failure_threshold=settings.get("failure_threshold", 3),
            sensitive_scopes=frozenset(str(s).lower() for s in sensitive)
            if isinstance(sensitive, list) and sensitive else DEFAULT_SENSITIVE,
            charge=charge,
        )

    @property
    def providers(self) -> list[ProviderConfig]:
        return list(self._providers)

    def _skip_reason(self, p: ProviderConfig, scope: str) -> str:
        if not p.enabled:
            return "DISABLED"
        if scope in self._sensitive and p.kind != "local":
            return "SENSITIVE_SCOPE"
        if p.kind == "cloud" and not p.allowed_scopes:
            return "SCOPE_NOT_ALLOWED"
        if p.allowed_scopes and scope not in p.allowed_scopes:
            return "SCOPE_NOT_ALLOWED"
        if self._cooldown_until.get(p.name, 0.0) > self._now():
            return "COOLDOWN"
        return ""

    def _failed(self, p: ProviderConfig) -> None:
        n = self._failures.get(p.name, 0) + 1
        if n >= self._threshold:
            self._cooldown_until[p.name] = self._now() + p.cooldown_s
            n = self._threshold - 1  # 冷却结束后再失败一次即重新熔断
        self._failures[p.name] = n

    @staticmethod
    def _retryable(status: int) -> bool:
        return status in _RETRYABLE_STATUS or 500 <= status <= 599

    def refine(self, prompt: str, scope: str = "private", validator=None) -> dict:
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("prompt must be a non-empty string")
        scope_key = (scope or "").strip().lower()
        records: list[dict] = []
        first_attempted: str | None = None

        for p in self._providers:
            reason = self._skip_reason(p, scope_key)
            if reason:
                records.append({"name": p.name, "attempts": 0, "last_code": reason})
                continue
            rec = {"name": p.name, "attempts": 0, "last_code": None}
            records.append(rec)
            if first_attempted is None:
                first_attempted = p.name
            if self._attempt_provider(p, prompt, validator, rec):
                return {"text": rec.pop("_text"), "provider": p.name, "model": p.model,
                        "attempts": records, "degraded": p.name != first_attempted}
            self._failed(p)
        raise RefineError(records)

    def _attempt_provider(self, p: ProviderConfig, prompt: str, validator, rec: dict) -> bool:
        validation_retried = False
        for attempt in range(1, p.max_attempts + 1):
            rec["attempts"] = attempt
            retryable = False
            try:
                text, usage = self._caller(p, prompt, p.timeout_s)
            except ProviderTimeout:
                rec["last_code"] = "TIMEOUT"
                retryable = True
            except ProviderConnection:
                rec["last_code"] = "CONNECTION"
                retryable = True
            except ProviderHTTPError as e:
                rec["last_code"] = f"HTTP_{e.status}"
                retryable = self._retryable(e.status)
            except ProviderError as e:
                rec["last_code"] = e.code
                retryable = e.retryable
            except Exception:  # noqa: BLE001  不向调用方泄露细节
                rec["last_code"] = "INTERNAL"
                retryable = False
            else:
                if self._charge is not None:
                    try:
                        allowed = self._charge(p, usage)
                    except BudgetExceeded:
                        allowed = False
                    if allowed is False:
                        rec["last_code"] = "BUDGET_EXCEEDED"
                        return False
                if validator is not None and not self._valid(validator, text):
                    rec["last_code"] = "VALIDATION_FAILED"
                    if attempt < p.max_attempts and not validation_retried:
                        validation_retried = True
                        continue
                    return False
                self._failures[p.name] = 0
                rec["last_code"] = "OK"
                rec["_text"] = text
                return True
            if not retryable:
                return False
        return False

    @staticmethod
    def _valid(validator, text: str) -> bool:
        try:
            return bool(validator(text))
        except Exception:  # noqa: BLE001  校验器异常按不合格处理
            return False


__all__ = [
    "BudgetExceeded", "ConfigError", "DEFAULT_SENSITIVE", "HttpCaller",
    "ProviderConfig", "ProviderConnection", "ProviderError", "ProviderHTTPError",
    "ProviderTimeout", "RefineError", "RefineRouter", "load_config",
]
