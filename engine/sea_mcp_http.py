# -*- coding: utf-8 -*-
"""记忆之海五工具只读 MCP Streamable HTTP 门面。

定位：跨机调用时 stdio 不可用，本模块把 **同一个** SeaMcp 服务以
stateless Streamable HTTP 暴露出来；只做传输，不复制工具实现：
- 五工具表、Policy/RefKey 环境绑定、只读连接、错误分层全部来自
  engine/sea_mcp_server.py（import SeaMcp，不修改它）。
- HTTP 层只负责：路由、Bearer 校验、64 KiB 正文上限、JSON-RPC 帧收发。

协议（v1，无 SSE、无会话）：
- POST /mcp  请求体单条 JSON-RPC 2.0 对象（utf-8）→ 200 application/json 单条；
  通知（无 id）→ 202 空体；坏 JSON → 400 + JSON-RPC -32700；
  非对象/未知方法由 SeaMcp 按 -32600/-32601 处理。
- GET  /mcp  → 405（Allow: POST）；不伪造 Mcp-Session-Id（无状态）。
- GET  /health（可选）→ {"ok":true,"transport":"streamable-http","read_only":true}，
  不含路径/库名/统计；不带业务数据，故免令牌（探活需要）。
- GET  /brief→ {"block","items","truncated","count"}：用
  engine/sea_inject.build 按环境策略（APCA_CALLER_ID/SCOPES/LEVELS/CHANNELS）
  取最近 7 天的可见人话，给 DSH 首步注入插件用。Bearer 与 /mcp 同一令牌集；
  只读；空结果 block="" 且 200；内部错误 fail-open 成 block="" 且 200，
  另带 {"error":"BRIEF_UNAVAILABLE"}（不含路径/SQL/异常栈）。
  POST /brief → 405（Allow: GET）。
- 其他路径 → 404；其他方法 → 405。

安全：
- 默认 127.0.0.1；--host 可改。绑定非回环且无令牌 → 拒绝启动（退出码 2）。
- Bearer 静态令牌：--token-file（每行一枚）或环境 APCA_HTTP_TOKEN；
  缺/错 Authorization → 401 + WWW-Authenticate: Bearer。
- 请求体、令牌、查询词一律不写日志；服务正常时 stderr 只有一行 ready。
- 只读：tools/call 经 SeaMcp 用 mode=ro + query_only 连接，不 DDL、不写库。

用法：
    python -m engine.sea_mcp_http --root <数据目录> --port 8081
    python -m engine.sea_mcp_http --root <数据目录> --port 8081 --token-file <path>
    APCA_HTTP_TOKEN=<token> python -m engine.sea_mcp_http --root <数据目录>

未实现（v1 有意留空）：SSE 下行、会话（Mcp-Session-Id/Last-Event-ID）、
限流、审计落库；这些需要既有文件配合，留待后续任务。
"""
from __future__ import annotations

import argparse
import hmac
import ipaddress
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import sea_inject  # noqa: E402  /brief 复用同一注入块生成器（只读）
import sea_mcp_server as sea_mcp  # noqa: E402  复用同一门面核心

PROTOCOL_VERSION = sea_mcp.PROTOCOL_VERSION
SERVER_INFO = sea_mcp.SERVER_INFO
DB_FILENAME = sea_mcp.DB_FILENAME
TOOL_NAMES = sea_mcp.TOOL_NAMES
ConfigError = sea_mcp.ConfigError

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8081
MAX_BODY = 64 * 1024          # 单请求正文上限：64 KiB
MAX_DRAIN = 1024 * 1024       # 超限时最多丢弃 1 MiB 再回 413（客户端可读到响应）
ENV_HTTP_TOKEN = "APCA_HTTP_TOKEN"
MCP_PATH = "/mcp"
HEALTH_PATH = "/health"
BRIEF_PATH = "/brief"
BRIEF_DAYS = 7                # /brief 固定时间窗：最近 7 天
CODE_BRIEF_UNAVAILABLE = "BRIEF_UNAVAILABLE"

_RPC_PARSE_ERROR = -32700
_RPC_INTERNAL_ERROR = -32603
_CONTENT_TYPE_JSON = "application/json"


# ---------- 配置（令牌 / 绑定 / 环境策略） ----------

def is_loopback(host: str) -> bool:
    """保守判定：只有明确的回环地址/名字才算回环；解析失败按非回环处理。"""
    h = (host or "").strip().strip("[]").strip().lower()
    if not h:
        return False
    if h == "localhost":
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


def _read_token_file(path: str | Path) -> set[str]:
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        raise ConfigError("cannot read token file") from None
    tokens = {line.strip() for line in text.splitlines() if line.strip()}
    if not tokens:
        raise ConfigError("token file is empty")
    return tokens


def resolve_tokens(token_file: str | None = None, environ=None) -> frozenset[str]:
    """令牌来源：--token-file（每行一枚）与 APCA_HTTP_TOKEN 取并集。"""
    env = os.environ if environ is None else environ
    tokens: set[str] = set()
    if token_file:
        tokens |= _read_token_file(token_file)
    raw = (env.get(ENV_HTTP_TOKEN) or "").strip()
    if raw:
        tokens.add(raw)
    return frozenset(tokens)


def _normalize_tokens(token) -> frozenset[str]:
    if token is None:
        return frozenset()
    if isinstance(token, str):
        t = token.strip()
        return frozenset([t]) if t else frozenset()
    items = set()
    for item in token:
        t = str(item).strip()
        if t:
            items.add(t)
    return frozenset(items)


# ---------- HTTP 处理（传输层，不实现工具） ----------

def _make_handler(root: Path, tokens: frozenset[str], policy, ref_key):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = 30                     # 慢客户端兜底，避免 handler 线程常驻
        server_version = "apca-sea/0.1"
        sys_version = ""                 # 不暴露解释器版本

        app_root = root
        app_tokens = tokens
        app_policy = policy
        app_ref_key = ref_key

        # 分发前的默认值：异常兜底路径也能安全发响应。
        _body_length = 0
        _body_read = False
        _content_length_bad = False

        # -- 日志：请求体/令牌/查询词一律不落日志 --
        def log_message(self, fmt, *args):  # noqa: A002 - 覆盖标准签名
            pass

        # -- 响应工具 --
        def _send(self, status: int, body: bytes = b"", *, content_type=None,
                  extra=None, close: bool = False) -> None:
            pending = self._body_length > 0 and not self._body_read
            if pending:
                close = True
            self.send_response(status)
            if content_type:
                self.send_header("Content-Type", content_type)
            for key, value in (extra or {}).items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(body)))
            if close:
                self.send_header("Connection", "close")
                self.close_connection = True
            self.end_headers()
            if body and self.command != "HEAD":
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True

        def _send_json(self, status: int, obj, *, extra=None, close: bool = False) -> None:
            data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self._send(status, data, content_type=_CONTENT_TYPE_JSON,
                       extra=extra, close=close)

        def _send_rpc_error(self, status: int, code: int, message: str,
                            rid=None, *, close: bool = False) -> None:
            self._send_json(status, sea_mcp._rpc_error(rid, code, message),
                            close=close)

        # -- 请求体长度（在路由前解析，便于决定 keep-alive 是否可复用） --
        def _parse_content_length(self) -> int | None:
            raw = self.headers.get("Content-Length")
            if raw is None:
                return None
            try:
                length = int(raw.strip())
            except (TypeError, ValueError):
                return -1
            return length

        # -- 鉴权：静态 Bearer，常数时间比较 --
        def _bearer_ok(self) -> bool:
            if not self.app_tokens:
                return True
            auth = self.headers.get("Authorization") or ""
            parts = auth.split(None, 1)
            if len(parts) != 2 or parts[0].lower() != "bearer":
                return False
            supplied = parts[1].strip()
            return any(hmac.compare_digest(supplied, t) for t in self.app_tokens)

        # -- 超限正文：有限时间丢弃（让客户端能读到 413），不无限阻塞 --
        def _drain_over_limit(self) -> None:
            if self._body_length > MAX_DRAIN:
                return
            try:
                old_timeout = self.connection.gettimeout()
            except OSError:
                old_timeout = None
            try:
                self.connection.settimeout(0.25)
                self.rfile.read(self._body_length)
                self._body_read = True
            except (TimeoutError, OSError):
                pass
            finally:
                try:
                    self.connection.settimeout(
                        old_timeout if old_timeout is not None else self.timeout)
                except OSError:
                    pass

        # -- /brief：只读注入块（与 /mcp 同一 Bearer/环境策略） --
        def _brief_payload(self) -> dict:
            empty = {"block": "", "items": [], "truncated": False, "count": 0}
            try:
                res = sea_inject.build(
                    self.app_root,
                    caller=self.app_policy.caller,
                    scopes=tuple(self.app_policy.scopes),
                    levels=tuple(self.app_policy.levels),
                    channels=tuple(self.app_policy.channels),
                    days=BRIEF_DAYS,
                )
                payload = {
                    "block": str(res.get("block") or ""),
                    "items": list(res.get("items") or []),
                    "truncated": bool(res.get("truncated")),
                    "count": int(res.get("count") or 0),
                }
            except Exception:  # noqa: BLE001 - fail-open：只回稳定信息
                payload = dict(empty, error=CODE_BRIEF_UNAVAILABLE)
            if not payload["block"]:
                payload["items"] = []
                payload["count"] = 0
            return payload

        def _send_brief(self) -> None:
            self._send_json(200, self._brief_payload())

        # -- 唯一的分发入口 --
        def _dispatch(self) -> None:
            raw_len = self._parse_content_length()
            self._body_length = max(raw_len, 0) if isinstance(raw_len, int) else 0
            self._content_length_bad = raw_len == -1
            self._body_read = False

            parsed = urlparse(self.path)
            path = parsed.path

            if path == HEALTH_PATH:
                if self.command != "GET":
                    self._send(405, b"", extra={"Allow": "GET"})
                else:
                    self._send_json(200, {"ok": True, "transport": "streamable-http",
                                          "read_only": True})
                return

            if path == BRIEF_PATH:
                if self.command != "GET":
                    self._send(405, b"", extra={"Allow": "GET"})
                    return
                if not self._bearer_ok():
                    self._send(401, b"", extra={"WWW-Authenticate": "Bearer"},
                               close=True)
                    return
                self._send_brief()
                return

            if path != MCP_PATH:
                self._send(404, b"")
                return

            # v1 无 SSE：/mcp 只接受 POST。
            if self.command != "POST":
                self._send(405, b"", extra={"Allow": "POST"})
                return

            if not self._bearer_ok():
                self._send(401, b"", extra={"WWW-Authenticate": "Bearer"}, close=True)
                return

            if self._content_length_bad:
                self._send(400, b"", close=True)
                return
            if self._body_length > MAX_BODY:
                # 声明超限即拒绝；小超限先有限丢弃再回，避免客户端写一半收不到响应。
                self._drain_over_limit()
                self._send(413, b"", close=True)
                return
            if raw_len is None:  # 无 Content-Length（含 chunked）：v1 不支持
                self._send(411, b"", close=True)
                return

            body = self.rfile.read(self._body_length)
            self._body_read = True

            try:
                request = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                self._send_rpc_error(400, _RPC_PARSE_ERROR, "parse error")
                return

            app = None
            try:
                app = sea_mcp.SeaMcp(self.app_root, policy=self.app_policy,
                                     ref_key=self.app_ref_key)
                response = app.handle_rpc(request)
            except Exception:  # noqa: BLE001 - 稳定 500，不带 traceback/路径
                rid = request.get("id") if isinstance(request, dict) else None
                self._send_rpc_error(500, _RPC_INTERNAL_ERROR, "internal error", rid)
                return
            finally:
                if app is not None:
                    app.close()

            if response is None:  # 通知：202 空体，不伪造 session 头
                self._send(202, b"")
            else:
                self._send_json(200, response)

        def _dispatch_guarded(self) -> None:
            try:
                self._dispatch()
            except (BrokenPipeError, ConnectionResetError):
                self.close_connection = True
            except Exception:  # noqa: BLE001 - 不让异常/路径进 stderr
                rid = None
                try:
                    self._send_rpc_error(500, _RPC_INTERNAL_ERROR, "internal error", rid)
                except Exception:  # noqa: BLE001
                    pass
                self.close_connection = True

        def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler 约定
            self._dispatch_guarded()

        def do_POST(self):  # noqa: N802
            self._dispatch_guarded()

        def do_HEAD(self):  # noqa: N802
            self._dispatch_guarded()

        def do_PUT(self):  # noqa: N802
            self._dispatch_guarded()

        def do_PATCH(self):  # noqa: N802
            self._dispatch_guarded()

        def do_DELETE(self):  # noqa: N802
            self._dispatch_guarded()

        def do_OPTIONS(self):  # noqa: N802
            self._dispatch_guarded()

    return Handler


class _McpHTTPServer(ThreadingHTTPServer):
    """线程化服务器；异常不写 stderr（日志纪律：正常只有一行 ready）。"""

    daemon_threads = True

    def handle_error(self, request, client_address):
        pass


# ---------- 可测工厂 ----------

def create_server(root, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT,
                  token=None):
    """构造 HTTP 服务：(httpd, 实际端口)。不启动；调用方负责 serve_forever。

    token 可为单枚字符串、可迭代令牌集合或 None。非回环 host 且无令牌时
    抛 ConfigError（CLI 退出码 2）。root 只读使用，不存在也不会被创建。
    """
    bind_host = (host or DEFAULT_HOST).strip() or DEFAULT_HOST
    tokens = _normalize_tokens(token)
    if not is_loopback(bind_host) and not tokens:
        raise ConfigError(
            "refusing to bind a non-loopback host without a bearer token")
    policy = sea_mcp.policy_from_env()
    ref_key = sea_mcp.ref_key_from_env()  # 非法 hex → ConfigError，提前失败
    try:
        port_num = int(port)
        httpd = _McpHTTPServer((bind_host, port_num),
                               _make_handler(Path(root), tokens, policy, ref_key))
    except (OSError, OverflowError, ValueError):
        raise ConfigError(f"cannot listen on {bind_host}:{port}") from None
    return httpd, httpd.server_address[1]


# ---------- CLI ----------

def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        prog="sea_mcp_http",
        description="APCA 记忆之海五工具只读 MCP Streamable HTTP 门面")
    ap.add_argument("--root", required=True, help="数据目录（内含 mcv.db）")
    ap.add_argument("--host", default=DEFAULT_HOST, help="绑定地址（默认 127.0.0.1）")
    ap.add_argument("--port", type=int, default=DEFAULT_PORT,
                    help="端口（默认 8081；0 由系统分配）")
    ap.add_argument("--token-file", help="Bearer 令牌文件（每行一枚）")
    args = ap.parse_args(argv)

    try:
        tokens = resolve_tokens(args.token_file)
        httpd, port = create_server(args.root, args.host, args.port, token=tokens)
    except ConfigError as exc:
        # 只说明原因：不带令牌、正文或数据路径。
        print(f"config error: {exc}", file=sys.stderr)
        return 2

    try:
        print(f"apca-sea streamable-http facade ready (read-only) "
              f"on {args.host}:{port}", file=sys.stderr, flush=True)
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
