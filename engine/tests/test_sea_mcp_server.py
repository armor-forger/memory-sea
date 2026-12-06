# -*- coding: utf-8 -*-
"""五工具 stdio MCP 门面测试。

全部 tmp_path 合成数据；不读真实会话、不联网、不常驻。
覆盖：握手/ping/通知、tools/list 恰好五个、检索命中→展开→伪造 ref、
策略只来自 env（改 env 后私有不可见）、参数自声明 scope 被拒、
未知方法 -32601、连接只读写入必败、db 缺失不崩、密钥不回显、
逐行传输（空行忽略/坏行 -32700）、一条 subprocess 真 stdio 握手。
"""
import io
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_fixtures as fx  # noqa: E402
import sea_ingest  # noqa: E402
import sea_mcp_server as mcp  # noqa: E402
import sea_project  # noqa: E402
import sea_query  # noqa: E402
import sea_schema  # noqa: E402

SID = "s-1"
FIVE = ["memory_search", "cooccur_search", "entity_timeline",
        "shell_get", "memory_fetch"]
ENV_KEYS = ("APCA_CALLER_ID", "APCA_SCOPES", "APCA_LEVELS",
            "APCA_CHANNELS", "APCA_REF_KEY")


def _clean_env(monkeypatch):
    for k in ENV_KEYS:
        monkeypatch.delenv(k, raising=False)


def _make_db(root: Path) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    db = sea_schema.connect(root / mcp.DB_FILENAME)
    sea_ingest.archive(db, fx.batch(SID, fx.two_turn_session(SID)))
    sea_project.project(db, SID)
    db.close()
    return root


@pytest.fixture()
def app(tmp_path, monkeypatch):
    _clean_env(monkeypatch)
    _make_db(tmp_path)
    a = mcp.SeaMcp(tmp_path)
    yield a
    a.close()


def _rpc(app, method, params=None, rid=1):
    req = {"jsonrpc": "2.0", "id": rid, "method": method}
    if params is not None:
        req["params"] = params
    return app.handle_rpc(req)


def _call(app, tool, args, rid=10):
    return _rpc(app, "tools/call", {"name": tool, "arguments": args}, rid=rid)


def _payload(resp) -> dict:
    assert "result" in resp, resp
    content = resp["result"]["content"]
    assert len(content) == 1 and content[0]["type"] == "text"
    return json.loads(content[0]["text"])


# ---------- 协议 ----------

def test_initialize_handshake(app):
    r = _rpc(app, "initialize", {})
    res = r["result"]
    assert res["protocolVersion"] == "2024-11-05"
    assert "tools" in res["capabilities"]
    assert res["serverInfo"] == {"name": "apca-sea", "version": "0.1.0"}


def test_ping(app):
    assert _rpc(app, "ping")["result"] == {}


def test_notifications_get_no_response(app):
    assert app.handle_rpc({"jsonrpc": "2.0",
                           "method": "notifications/initialized"}) is None
    # 未知方法但无 id（通知）同样静默
    assert app.handle_rpc({"jsonrpc": "2.0",
                           "method": "some/unknown_notify"}) is None


def test_unknown_method_returns_32601(app):
    r = _rpc(app, "tools/run", {})
    assert r["error"]["code"] == -32601


def test_tools_list_exactly_five(app):
    tools = _rpc(app, "tools/list")["result"]["tools"]
    assert [t["name"] for t in tools] == FIVE
    for t in tools:
        assert t["description"]
        schema = t["inputSchema"]
        assert schema["type"] == "object"
        assert schema["additionalProperties"] is False


def test_stdio_loop_ignores_blank_line_and_reports_parse_error(app, monkeypatch):
    lines = "\n".join([
        "",
        json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
        "   ",
        "{definitely not json",
    ]) + "\n"
    monkeypatch.setattr(sys, "stdin", io.StringIO(lines))
    out = io.StringIO()
    monkeypatch.setattr(sys, "stdout", out)
    mcp.serve_stdio(app)
    responses = [json.loads(l) for l in out.getvalue().splitlines() if l.strip()]
    assert len(responses) == 2
    assert responses[0] == {"jsonrpc": "2.0", "id": 1, "result": {}}
    assert responses[1]["error"]["code"] == -32700


# ---------- 检索/展开/伪造 ref ----------

def test_memory_search_hit(app):
    resp = _call(app, "memory_search", {"query": "星河"})
    assert resp["result"]["isError"] is False
    payload = _payload(resp)
    assert payload["locked"] is True and len(payload["matches"]) == 1
    assert payload["matches"][0]["ref"].startswith("r1.")


def test_memory_fetch_expands(app):
    ref = _payload(_call(app, "memory_search",
                         {"query": "星河"}))["matches"][0]["ref"]
    resp = _call(app, "memory_fetch", {"ref": ref, "expand": "excerpt"})
    assert resp["result"]["isError"] is False
    items = _payload(resp)["items"]
    assert items and "星河" in items[0]["text"]


def test_memory_fetch_forged_ref_is_error_without_leak(app, tmp_path):
    resp = _call(app, "memory_fetch",
                 {"ref": "r1.Zm9yZ2Vk.failsign1", "expand": "excerpt"})
    assert resp["result"]["isError"] is True
    payload = _payload(resp)
    # 正文只有稳定码与 request_id
    assert set(payload) == {"code", "request_id"}
    assert payload["code"] == "INVALID_ARGUMENT"
    text = resp["result"]["content"][0]["text"]
    for bad in (str(tmp_path), mcp.DB_FILENAME, "SELECT", "星河"):
        assert bad not in text


def test_cooccur_and_shell_and_timeline_callable(app):
    ok = _call(app, "cooccur_search", {"term": "星河"})
    assert ok["result"]["isError"] is False
    assert "pairs" in _payload(ok)
    tl = _call(app, "entity_timeline", {"entity": "星河"})
    assert tl["result"]["isError"] is False
    assert "events" in _payload(tl)
    sh = _call(app, "shell_get", {"domain": "work"})
    assert sh["result"]["isError"] is False
    assert _payload(sh)["shells"] == []  # C4 未填充：空集而非报错


# ---------- 策略只来自环境 ----------

def test_tool_argument_scope_rejected(app):
    resp = _call(app, "memory_search", {"query": "星河", "scope": "public"})
    assert resp["result"]["isError"] is True
    assert _payload(resp)["code"] == "INVALID_ARGUMENT"
    for bad in ("caller_id", "path", "audit", "agent_id"):
        r = _call(app, "memory_search", {"query": "x", bad: "y"})
        assert r["result"]["isError"] is True
        assert _payload(r)["code"] == "INVALID_ARGUMENT"


def test_policy_from_env_scopes_gate_visibility(tmp_path, monkeypatch):
    root = _make_db(tmp_path / "env")
    _clean_env(monkeypatch)
    a1 = mcp.SeaMcp(root)
    try:
        assert a1.policy.caller == "owner"  # 默认身份
        assert a1.policy.scopes == frozenset({"private"})
        resp = _call(a1, "memory_search", {"query": "星河"})
        assert resp["result"]["isError"] is False
        assert len(_payload(resp)["matches"]) == 1
    finally:
        a1.close()
    # 改环境：无 private 授权后同库不可见（空集，不报错、不回显存在性）
    monkeypatch.setenv("APCA_SCOPES", "team")
    a2 = mcp.SeaMcp(root)
    try:
        resp2 = _call(a2, "memory_search", {"query": "星河"})
        assert resp2["result"]["isError"] is False
        assert _payload(resp2)["matches"] == []
        # 参数里自声明 scope 救不回来
        resp3 = _call(a2, "memory_search", {"query": "星河", "scope": "private"})
        assert resp3["result"]["isError"] is True
    finally:
        a2.close()


def test_ref_key_env_injected_and_never_printed(tmp_path, monkeypatch):
    root = _make_db(tmp_path / "keys")
    _clean_env(monkeypatch)
    a = mcp.SeaMcp(root)
    try:
        ref = _payload(_call(a, "memory_search",
                             {"query": "星河"}))["matches"][0]["ref"]
    finally:
        a.close()
    key_hex = "00112233445566778899aabbccddeeff"
    monkeypatch.setenv("APCA_REF_KEY", key_hex)
    b = mcp.SeaMcp(root)
    try:
        assert b.ref_key == bytes.fromhex(key_hex)
        resp = _call(b, "memory_fetch", {"ref": ref, "expand": "excerpt"})
        assert resp["result"]["isError"] is True  # 旧 ref 在新密钥下不可解
        assert _payload(resp)["code"] == "INVALID_ARGUMENT"
        out = json.dumps(resp, ensure_ascii=False)
        assert key_hex not in out and key_hex.upper() not in out
    finally:
        b.close()
    # 非法 hex 是配置错误，不启动服务
    monkeypatch.setenv("APCA_REF_KEY", "zz-not-hex")
    with pytest.raises(mcp.ConfigError):
        mcp.SeaMcp(root)


# ---------- 只读与缺库 ----------

def test_connection_is_readonly(app):
    conn = app.connection()
    with pytest.raises(sqlite3.OperationalError):
        conn.execute("INSERT INTO apca_sea_slices(slice_id,sid,window_id,scope_id,"
                     "level,text,chunk_hash,projection_version,created_at)"
                     " VALUES('x','s','w','private','fact','t','h','p',0)")
    with pytest.raises(sqlite3.OperationalError):
        conn.execute("DELETE FROM apca_sea_slice_members")
    with pytest.raises(sqlite3.OperationalError):
        conn.execute("CREATE TABLE sea_mcp_hack(x)")


def test_db_missing_initialize_ok_call_readable_error(tmp_path, monkeypatch):
    _clean_env(monkeypatch)
    missing = tmp_path / "nowhere"
    a = mcp.SeaMcp(missing)  # 构造不碰库
    try:
        assert (missing / mcp.DB_FILENAME).exists() is False
        assert "result" in _rpc(a, "initialize", {})   # initialize 仍可回
        assert "tools" in _rpc(a, "tools/list")["result"]
        resp = _call(a, "memory_search", {"query": "x"})
        assert resp["result"]["isError"] is True       # 不崩溃
        payload = _payload(resp)
        assert payload["code"] == mcp.CODE_DB_UNAVAILABLE
        assert set(payload) == {"code", "request_id"}
        # 失败调用也不得把库建出来
        assert (missing / mcp.DB_FILENAME).exists() is False
    finally:
        a.close()


# ---------- 真 stdio 子进程端到端 ----------

def test_subprocess_stdio_roundtrip(tmp_path):
    root = _make_db(tmp_path / "data")
    app_root = Path(__file__).resolve().parents[2]
    msgs = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call",
         "params": {"name": "memory_search",
                    "arguments": {"query": "星河"}}},
        {"jsonrpc": "2.0", "id": 4, "method": "no/such", "params": {}},
    ]
    stdin_data = ("\n".join(json.dumps(m, ensure_ascii=False) for m in msgs)
                  + "\n\n").encode("utf-8")
    env = dict(os.environ)
    for k in ENV_KEYS:
        env.pop(k, None)
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run(
        [sys.executable, "-m", "engine.sea_mcp_server", "--root", str(root)],
        cwd=str(app_root), input=stdin_data,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        timeout=120, env=env)
    assert proc.returncode == 0, proc.stderr.decode("utf-8", "replace")[:2000]
    lines = [l for l in proc.stdout.decode("utf-8").splitlines() if l.strip()]
    assert len(lines) == 4  # 通知与空行不产生响应
    init = json.loads(lines[0])
    assert init["id"] == 1 and init["result"]["serverInfo"]["name"] == "apca-sea"
    listed = json.loads(lines[1])
    assert [t["name"] for t in listed["result"]["tools"]] == FIVE
    called = json.loads(lines[2])
    assert called["id"] == 3 and called["result"]["isError"] is False
    payload = json.loads(called["result"]["content"][0]["text"])
    assert payload["locked"] is True and payload["matches"]
    missing = json.loads(lines[3])
    assert missing["id"] == 4 and missing["error"]["code"] == -32601
