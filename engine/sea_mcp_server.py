# -*- coding: utf-8 -*-
"""记忆之海五工具 stdio MCP 门面。

纪律（与 sea_query 同口径，宁可少答，不可多泄）：
- 传输：stdin/stdout 逐行 JSON-RPC 2.0（utf-8，逐条 flush）；空行忽略。
- 身份只来自**进程环境**，绝不从工具参数读取：
    APCA_CALLER_ID  默认 owner
    APCA_SCOPES     逗号分隔，默认 private
    APCA_LEVELS     逗号分隔，默认 fact
    APCA_CHANNELS   逗号分隔，默认空
    APCA_REF_KEY    可选 hex；缺省按库路径派生（由 sea_query 完成）
- 只读：连接用 sea_query.open_readonly(root/mcv.db)，启动不建表、不 DDL、
  不构造 MCV、不写库；db 缺失时 initialize/ping/tools/list 照常，
  tools/call 返回稳定错误码而非崩溃。
- 错误分层：协议错误走 JSON-RPC error（-32700/-32600/-32601/-32602）；
  工具业务错误走 result.isError=true，正文只含稳定码与 request_id，
  不回显路径、SQL、prompt、原文或密钥。

用法（DSH mcp stdio 条目）：
    command: python  args: [-m, engine.sea_mcp_server, --root, <数据目录>]
    env: { APCA_CALLER_ID: owner, APCA_SCOPES: "private", ... }

注意：本模块与旧三工具 engine/mcp_server.py 并存，互不影响。
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import uuid
from pathlib import Path

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from sea_query import Policy, QueryError, SeaQuery, open_readonly  # noqa: E402

PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {"name": "apca-sea", "version": "0.1.0"}
DB_FILENAME = "mcv.db"

ENV_CALLER = "APCA_CALLER_ID"
ENV_SCOPES = "APCA_SCOPES"
ENV_LEVELS = "APCA_LEVELS"
ENV_CHANNELS = "APCA_CHANNELS"
ENV_REF_KEY = "APCA_REF_KEY"

# QueryError 允许透传的业务码；DB_UNAVAILABLE 是库缺失/不可开的稳定码。
_PASSTHROUGH_CODES = ("INVALID_ARGUMENT", "NOT_FOUND")
CODE_DB_UNAVAILABLE = "DB_UNAVAILABLE"

TOOL_NAMES = ("memory_search", "cooccur_search", "entity_timeline",
              "shell_get", "memory_fetch")


class ConfigError(Exception):
    """进程配置错误；消息绝不携带密钥值。"""


# ---------- 工具表（§8 冻结字段；描述只写用途，不写内部实现） ----------

def _limit_prop(max_: int = 20) -> dict:
    return {"type": "integer", "minimum": 1, "maximum": max_, "default": 8,
            "description": "返回条数上限 1–20，缺省 8。"}


TOOLS = [
    {
        "name": "memory_search",
        "description": ("按关键词检索记忆：命中一到四条时锁定并给出短答提示与"
                        "引用 ref，否则给出收窄维度。多词为 AND。"),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string",
                          "description": "关键词，空格/逗号等分隔，多词 AND；去首尾空白后 1–256 码点。"},
                "terms": {"type": "array", "items": {"type": "string"}, "maxItems": 3,
                          "description": "补充收窄词，最多 3 个。"},
                "domain": {"type": "string", "description": "域过滤（可选）。"},
                "limit": _limit_prop(),
            },
            "required": ["query"],
            "additionalProperties": False,
        },
    },
    {
        "name": "cooccur_search",
        "description": ("共现检索：查找常与给定实体一同出现的人、物与线索，"
                         "附可展开的证据 ref。"),
        "inputSchema": {
            "type": "object",
            "properties": {
                "term": {"type": "string",
                         "description": "目标实体词，去首尾空白后 1–256 码点。"},
                "domain": {"type": "string", "description": "域过滤（可选）。"},
                "depth": {"type": "integer", "enum": [1],
                          "description": "扩散深度，当前仅支持 1。"},
                "limit": _limit_prop(),
            },
            "required": ["term"],
            "additionalProperties": False,
        },
    },
    {
        "name": "entity_timeline",
        "description": "实体时间线：按证据时间升序列出与实体相关的事件，附引用 ref。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "entity": {"type": "string",
                           "description": "实体名，去首尾空白后 1–256 码点。"},
                "from": {"type": "string", "format": "date-time",
                         "description": "起始时间（UTC ISO-8601，含）。"},
                "to": {"type": "string", "format": "date-time",
                       "description": "结束时间（UTC ISO-8601，不含）。"},
                "limit": _limit_prop(),
            },
            "required": ["entity"],
            "additionalProperties": False,
        },
    },
    {
        "name": "shell_get",
        "description": ("取现行壳信息：按事件 ID 单查，或按域（可带业务状态）列表；"
                         "event_id 与 domain 二选一。"),
        "inputSchema": {
            "type": "object",
            "properties": {
                "event_id": {"type": "string", "description": "事件 ID（与 domain 二选一）。"},
                "domain": {"type": "string", "description": "域 ID（与 event_id 二选一）。"},
                "status": {"type": "string", "description": "业务状态过滤（仅域列表时有效）。"},
                "limit": _limit_prop(),
            },
            "required": [],
            "additionalProperties": False,
        },
    },
    {
        "name": "memory_fetch",
        "description": ("按引用展开记忆：summary 取摘要（≤300 字），"
                         "excerpt 取原文节选（≤500 字）。"),
        "inputSchema": {
            "type": "object",
            "properties": {
                "ref": {"type": "string", "description": "检索结果给出的引用 ref。"},
                "expand": {"type": "string", "enum": ["summary", "excerpt"],
                           "description": "展开档位：summary 或 excerpt。"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 2, "default": 1,
                          "description": "展开条数 1–2，缺省 1。"},
            },
            "required": ["ref", "expand"],
            "additionalProperties": False,
        },
    },
]


# ---------- 环境策略（绝不从工具参数取身份/权限） ----------

def _split_env(env, name: str, default: str) -> frozenset[str]:
    raw = env.get(name)
    if raw is None:
        raw = default
    return frozenset(x.strip() for x in raw.split(",") if x.strip())


def policy_from_env(environ=None) -> Policy:
    env = os.environ if environ is None else environ
    return Policy(
        caller=(env.get(ENV_CALLER) or "").strip() or "owner",
        scopes=_split_env(env, ENV_SCOPES, "private"),
        levels=_split_env(env, ENV_LEVELS, "fact"),
        channels=_split_env(env, ENV_CHANNELS, ""),
    )


def ref_key_from_env(environ=None) -> bytes | None:
    """APCA_REF_KEY（hex）注入；未设置返回 None（由 sea_query 按库路径派生）。"""
    env = os.environ if environ is None else environ
    raw = env.get(ENV_REF_KEY)
    if raw is None or not raw.strip():
        return None
    try:
        key = bytes.fromhex(raw.strip())
    except ValueError:
        raise ConfigError(f"{ENV_REF_KEY} must be a non-empty hex string") from None
    if not key:
        raise ConfigError(f"{ENV_REF_KEY} must be a non-empty hex string")
    return key


# ---------- 门面核心（可单测：handle_rpc / call_tool） ----------

class SeaMcp:
    """五工具 stdio 门面：一条 stdin 行 → 一条 stdout 响应（通知无响应）。"""

    def __init__(self, root: str | Path, *, policy: Policy | None = None,
                 ref_key: bytes | None = None, db_filename: str = DB_FILENAME,
                 environ=None):
        self.root = Path(root)
        self.db_path = self.root / db_filename
        self.policy = policy if policy is not None else policy_from_env(environ)
        self.ref_key = ref_key if ref_key is not None else ref_key_from_env(environ)
        self._conn: sqlite3.Connection | None = None

    # ---- 连接：惰性只读，启动零副作用 ----
    def connection(self) -> sqlite3.Connection:
        if self._conn is None:
            self._conn = open_readonly(self.db_path)
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    def _query(self) -> SeaQuery:
        return SeaQuery(self.connection(), self.policy, ref_key=self.ref_key)

    # ---- tools/call ----
    def call_tool(self, name, arguments):
        """返回 (payload, is_error)。错误正文只有稳定码 + request_id。"""
        request_id = uuid.uuid4().hex
        if not isinstance(name, str) or name not in TOOL_NAMES:
            return self._error("INVALID_ARGUMENT", request_id), True
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            return self._error("INVALID_ARGUMENT", request_id), True
        try:
            fn = getattr(self._query(), name)
            return fn(**arguments), False
        except QueryError as e:
            code = e.code if e.code in _PASSTHROUGH_CODES else "INVALID_ARGUMENT"
            return self._error(code, request_id), True
        except TypeError:
            # 参数形状不合法（如保留名 self/db），按非法入参处理，不透露内部签名。
            return self._error("INVALID_ARGUMENT", request_id), True
        except sqlite3.Error:
            # 库缺失/损坏：可读错误而非崩溃；不回显路径。
            return self._error(CODE_DB_UNAVAILABLE, request_id), True

    @staticmethod
    def _error(code: str, request_id: str) -> dict:
        return {"code": code, "request_id": request_id}

    # ---- JSON-RPC ----
    def handle_rpc(self, req) -> dict | None:
        if not isinstance(req, dict):
            return _rpc_error(None, -32600, "invalid request")
        rid = req.get("id")
        method = req.get("method")
        if method == "initialize":
            result = {"protocolVersion": PROTOCOL_VERSION,
                      "capabilities": {"tools": {}},
                      "serverInfo": dict(SERVER_INFO)}
        elif method == "notifications/initialized":
            return None  # 通知无响应
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            params = req.get("params")
            name = params.get("name") if isinstance(params, dict) else None
            args = params.get("arguments") if isinstance(params, dict) else None
            payload, is_err = self.call_tool(name, args)
            result = {"content": [{"type": "text",
                                   "text": json.dumps(payload, ensure_ascii=False)}],
                      "isError": is_err}
        else:
            if rid is None:
                return None  # 未知通知静默
            return _rpc_error(rid, -32601, "method not found")
        if rid is None:
            return None
        return {"jsonrpc": "2.0", "id": rid, "result": result}


def _rpc_error(rid, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": rid, "error": {"code": code, "message": message}}


def serve_stdio(app: SeaMcp) -> None:
    """逐行读 stdin；只写协议消息到 stdout；空行忽略，坏行回 -32700。"""
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except ValueError:
            resp = _rpc_error(None, -32700, "parse error")
        else:
            resp = app.handle_rpc(req)
        if resp is not None:
            sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
            sys.stdout.flush()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        prog="sea_mcp_server",
        description="APCA 记忆之海五工具只读 MCP stdio 门面")
    ap.add_argument("--root", required=True, help="数据目录（内含 mcv.db）")
    args = ap.parse_args(argv)
    try:
        app = SeaMcp(args.root)
    except ConfigError as e:
        print(f"config error: {e}", file=sys.stderr)
        return 2
    try:
        sys.stdin.reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, ValueError):
        pass
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except (AttributeError, ValueError):
        pass
    print("apca-sea stdio facade ready (read-only)", file=sys.stderr)
    try:
        serve_stdio(app)
    finally:
        app.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
