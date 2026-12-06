# -*- coding: utf-8 -*-
"""五工具只读 MCP Streamable HTTP 门面测试。

全部 tmp_path 合成数据 + 真实回环监听端口（http.client 发真请求）；
不联网、不读真实库/会话/凭据、不常驻。覆盖：
initialize / tools/list 恰好五个 / memory_search 命中 / 伪造 ref 稳定错误 /
参数自声明 scope 被拒 / 未知方法 -32601 / 通知 202 空体 / 坏 JSON 400+-32700 /
GET /mcp 405+Allow / 未知路径 404 / 401 与正确令牌 200 / 64 KiB 上限 413 /
/health 不泄露路径与库名 / 调用前后库只读不变 / 缺库不崩 /
非回环无令牌拒绝启动（工厂 ConfigError、main 退出码 2）/ 非对象正文 -32600；
以及 task-17 的 GET /brief：令牌 200/无令牌 401、POST+HEAD 405、空库 block=""、
缺库 fail-open 稳定码、env scope/level 可见性、truncated 与行/字节预算。
"""
from __future__ import annotations

import contextlib
import http.client
import json
import sqlite3
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_fixtures as fx  # noqa: E402
import sea_ingest  # noqa: E402
import sea_mcp_http as httpf  # noqa: E402
import sea_mcp_server as mcp  # noqa: E402
import sea_project  # noqa: E402
import sea_schema  # noqa: E402

SID = "s-1"
FIVE = ["memory_search", "cooccur_search", "entity_timeline",
        "shell_get", "memory_fetch"]
ENV_KEYS = ("APCA_CALLER_ID", "APCA_SCOPES", "APCA_LEVELS", "APCA_CHANNELS",
            "APCA_REF_KEY", "APCA_HTTP_TOKEN")


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for key in ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def _make_db(root: Path) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    db = sea_schema.connect(root / mcp.DB_FILENAME)
    sea_ingest.archive(db, fx.batch(SID, fx.two_turn_session(SID)))
    sea_project.project(db, SID)
    db.close()
    return root


@contextlib.contextmanager
def _server(tmp_path, *, token=None, root=None):
    data_root = root if root is not None else _make_db(tmp_path / "data")
    httpd, port = httpf.create_server(data_root, "127.0.0.1", 0, token=token)
    thread = threading.Thread(
        target=lambda: httpd.serve_forever(poll_interval=0.02),
        name="sea-mcp-http-test", daemon=True)
    thread.start()
    try:
        yield data_root, port
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=10)


def _request(port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        return resp.status, dict(resp.getheaders()), data
    finally:
        conn.close()


def _post_raw(port, body: bytes, token=None, path="/mcp"):
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    return _request(port, "POST", path, body=body, headers=headers)


def _post_rpc(port, obj, token=None):
    body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
    status, headers, data = _post_raw(port, body, token=token)
    return status, headers, data


def _call(port, tool, args, rid=10, token=None):
    return _post_rpc(port, {"jsonrpc": "2.0", "id": rid, "method": "tools/call",
                            "params": {"name": tool, "arguments": args}},
                     token=token)


def _payload(body: bytes) -> dict:
    resp = json.loads(body)
    result = resp["result"]
    content = result["content"]
    assert len(content) == 1 and content[0]["type"] == "text"
    return json.loads(content[0]["text"])


# ---------- 协议 ----------

def test_initialize_over_http(tmp_path):
    with _server(tmp_path) as (_root, port):
        status, headers, body = _post_rpc(
            port, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                   "params": {"protocolVersion": "2024-11-05",
                              "capabilities": {}, "clientInfo": {"name": "t"}}})
        assert status == 200
        assert headers["Content-Type"] == "application/json"
        assert "Mcp-Session-Id" not in headers  # 无状态：不伪造会话
        resp = json.loads(body)
        assert resp["jsonrpc"] == "2.0" and resp["id"] == 1
        result = resp["result"]
        assert result["protocolVersion"] == "2024-11-05"
        assert result["serverInfo"]["name"] == "apca-sea"
        assert "tools" in result["capabilities"]


def test_tools_list_exactly_five(tmp_path):
    with _server(tmp_path) as (_root, port):
        status, _headers, body = _post_rpc(
            port, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        assert status == 200
        tools = json.loads(body)["result"]["tools"]
        assert [t["name"] for t in tools] == FIVE
        for tool in tools:
            assert tool["description"]
            assert tool["inputSchema"]["additionalProperties"] is False


def test_notification_returns_202_empty_body(tmp_path):
    with _server(tmp_path) as (_root, port):
        for notif in ({"jsonrpc": "2.0", "method": "notifications/initialized"},
                      {"jsonrpc": "2.0", "method": "some/unknown_notify"}):
            status, headers, body = _post_rpc(port, notif)
            assert status == 202
            assert body == b""
            assert headers["Content-Length"] == "0"
            assert "Mcp-Session-Id" not in headers


def test_bad_json_returns_400_parse_error(tmp_path):
    with _server(tmp_path) as (_root, port):
        status, headers, body = _post_raw(port, b"{definitely not json")
        assert status == 400
        assert headers["Content-Type"] == "application/json"
        resp = json.loads(body)
        assert resp["jsonrpc"] == "2.0"
        assert resp["id"] is None
        assert resp["error"]["code"] == -32700


def test_non_object_body_returns_32600(tmp_path):
    with _server(tmp_path) as (_root, port):
        status, _headers, body = _post_raw(port, b"[1, 2, 3]")
        assert status == 200
        assert json.loads(body)["error"]["code"] == -32600


def test_unknown_method_returns_32601(tmp_path):
    with _server(tmp_path) as (_root, port):
        status, _headers, body = _post_rpc(
            port, {"jsonrpc": "2.0", "id": 3, "method": "tools/run"})
        assert status == 200
        resp = json.loads(body)
        assert resp["id"] == 3
        assert resp["error"]["code"] == -32601


def test_get_mcp_405_allow_post(tmp_path):
    with _server(tmp_path) as (_root, port):
        status, headers, body = _request(port, "GET", "/mcp")
        assert status == 405
        assert headers["Allow"] == "POST"
        assert body == b""


def test_unknown_path_returns_404(tmp_path):
    with _server(tmp_path) as (_root, port):
        status, _headers, body = _post_rpc(
            port, {"jsonrpc": "2.0", "id": 4, "method": "ping"}, )
        # 先确认根路径正常，再验证未知路径
        assert status == 200
        assert _request(port, "POST", "/mcp/extra",
                        body=b"{}", headers={})[0] == 404
        assert _request(port, "GET", "/healthz")[0] == 404


def test_health_endpoint_has_no_path_or_db_name(tmp_path):
    with _server(tmp_path) as (root, port):
        status, headers, body = _request(port, "GET", "/health")
        assert status == 200
        assert headers["Content-Type"] == "application/json"
        assert json.loads(body) == {"ok": True, "transport": "streamable-http",
                                    "read_only": True}
        text = body.decode("utf-8")
        assert str(root) not in text
        assert mcp.DB_FILENAME not in text
        assert _request(port, "POST", "/health", body=b"{}")[0] == 405


# ---------- 工具 ----------

def test_memory_search_hit(tmp_path):
    with _server(tmp_path) as (_root, port):
        status, _headers, body = _call(port, "memory_search", {"query": "星河"})
        assert status == 200
        resp = json.loads(body)
        assert resp["result"]["isError"] is False
        payload = _payload(body)
        assert payload["locked"] is True
        assert len(payload["matches"]) >= 1
        assert payload["matches"][0]["ref"].startswith("r1.")


def test_memory_fetch_forged_ref_is_stable_error(tmp_path):
    with _server(tmp_path) as (root, port):
        status, _headers, body = _call(
            port, "memory_fetch",
            {"ref": "r1.Zm9yZ2Vk.failsign1", "expand": "excerpt"})
        assert status == 200
        resp = json.loads(body)
        assert resp["result"]["isError"] is True
        payload = _payload(body)
        # 正文只允许稳定码 + request_id
        assert set(payload) == {"code", "request_id"}
        assert payload["code"] == "INVALID_ARGUMENT"
        text = resp["result"]["content"][0]["text"]
        for bad in (str(root), mcp.DB_FILENAME, "SELECT", "星河"):
            assert bad not in text


def test_memory_fetch_expands_ref_over_two_requests(tmp_path):
    """跨两次 HTTP 请求：search 签发的 ref 必须能解码（默认 ref key 稳定）。"""
    with _server(tmp_path) as (_root, port):
        _status, _headers, body = _call(port, "memory_search",
                                        {"query": "星河"}, rid=20)
        ref = _payload(body)["matches"][0]["ref"]
        status, _headers, body = _call(
            port, "memory_fetch", {"ref": ref, "expand": "excerpt"}, rid=21)
        assert status == 200
        resp = json.loads(body)
        assert resp["result"]["isError"] is False
        items = _payload(body)["items"]
        assert items and "星河" in items[0]["text"]


def test_tool_argument_scope_rejected(tmp_path):
    with _server(tmp_path) as (_root, port):
        _status, _headers, body = _call(
            port, "memory_search", {"query": "星河", "scope": "public"})
        resp = json.loads(body)
        assert resp["result"]["isError"] is True
        assert _payload(body)["code"] == "INVALID_ARGUMENT"


# ---------- 安全：令牌 / 绑定 / 正文上限 ----------

def test_bearer_token_required_then_accepted(tmp_path):
    token = "unit-token-3f9a4c"
    with _server(tmp_path, token=token) as (_root, port):
        status, headers, body = _post_rpc(
            port, {"jsonrpc": "2.0", "id": 5, "method": "initialize"})
        assert status == 401
        assert headers["WWW-Authenticate"] == "Bearer"
        assert token.encode() not in body

        status, headers, _body = _post_rpc(
            port, {"jsonrpc": "2.0", "id": 5, "method": "initialize"},
            token="wrong-token")
        assert status == 401
        assert headers["WWW-Authenticate"] == "Bearer"

        status, _headers, body = _post_rpc(
            port, {"jsonrpc": "2.0", "id": 5, "method": "initialize"},
            token=token)
        assert status == 200
        assert json.loads(body)["result"]["serverInfo"]["name"] == "apca-sea"


def test_health_is_available_without_token(tmp_path):
    with _server(tmp_path, token="unit-token-3f9a4c") as (_root, port):
        status, _headers, body = _request(port, "GET", "/health")
        assert status == 200
        assert json.loads(body)["ok"] is True


def _ping_body(size: int) -> bytes:
    head = '{"jsonrpc":"2.0","id":1,"method":"ping","pad":"'
    tail = '"}'
    pad = size - len(head) - len(tail)
    assert pad >= 0
    return (head + "x" * pad + tail).encode("utf-8")


def test_body_over_64k_rejected_with_413(tmp_path):
    with _server(tmp_path) as (_root, port):
        # 恰好 64 KiB 的合法帧仍受理
        status, _headers, body = _post_raw(port, _ping_body(httpf.MAX_BODY))
        assert status == 200, body
        assert json.loads(body)["result"] == {}
        # 真实超限正文（服务端会先丢弃少量再回，客户端能读到响应）
        status, _headers, body = _post_raw(port, _ping_body(httpf.MAX_BODY + 1))
        assert status == 413
        assert body == b""
        # 声明超限但正文很小：按 Content-Length 拒绝
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            conn.putrequest("POST", "/mcp")
            conn.putheader("Content-Type", "application/json")
            conn.putheader("Content-Length", str(httpf.MAX_BODY * 2))
            conn.endheaders()
            conn.send(b"{}")
            resp = conn.getresponse()
            assert resp.status == 413
            resp.read()
        finally:
            conn.close()


def test_non_loopback_without_token_refuses_start(tmp_path):
    assert httpf.is_loopback("127.0.0.1")
    assert httpf.is_loopback("localhost")
    assert httpf.is_loopback("::1")
    assert not httpf.is_loopback("0.0.0.0")
    assert not httpf.is_loopback("::")
    with pytest.raises(httpf.ConfigError):
        httpf.create_server(tmp_path, "0.0.0.0", 0)


def test_main_refuses_non_loopback_without_token(tmp_path, capsys):
    rc = httpf.main(["--root", str(tmp_path), "--host", "0.0.0.0",
                     "--port", "0"])
    assert rc == 2
    err = capsys.readouterr().err
    lines = [ln for ln in err.splitlines() if ln.strip()]
    assert len(lines) == 1
    assert "non-loopback" in lines[0] and "token" in lines[0]
    assert str(tmp_path) not in err


# ---------- 只读 / 缺库 ----------

def _snapshot(root: Path) -> tuple:
    db_path = root / mcp.DB_FILENAME
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        tables = [row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
        counts = {name: conn.execute(
            f'SELECT COUNT(*) FROM "{name}"').fetchone()[0] for name in tables}
    finally:
        conn.close()
    files = sorted((p.name, p.stat().st_size) for p in root.iterdir())
    return db_path.stat().st_size, counts, files


def test_database_readonly_unchanged_across_calls(tmp_path):
    with _server(tmp_path) as (root, port):
        before = _snapshot(root)
        _post_rpc(port, {"jsonrpc": "2.0", "id": 1, "method": "initialize"})
        _post_rpc(port, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        _call(port, "memory_search", {"query": "星河"})
        _call(port, "memory_fetch",
              {"ref": "r1.Zm9yZ2Vk.failsign1", "expand": "summary"})
        _call(port, "shell_get", {"domain": "work"})
        after = _snapshot(root)
        assert after == before  # 行数、文件大小、目录条目均不变


def test_missing_db_initialize_ok_call_readable_error(tmp_path):
    missing = tmp_path / "nowhere"
    with _server(tmp_path, root=missing) as (root, port):
        status, _headers, body = _post_rpc(
            port, {"jsonrpc": "2.0", "id": 1, "method": "initialize"})
        assert status == 200
        assert json.loads(body)["result"]["serverInfo"]["name"] == "apca-sea"
        _status, _headers, body = _call(port, "memory_search", {"query": "x"})
        resp = json.loads(body)
        assert resp["result"]["isError"] is True
        payload = _payload(body)
        assert payload["code"] == "DB_UNAVAILABLE"
        assert set(payload) == {"code", "request_id"}
        assert (root / mcp.DB_FILENAME).exists() is False


# ---------- /brief：只读注入块端点 ----------

BRIEF_TOKEN = "unit-brief-7c2e91"


def _recent_events(events, *, age_ms=60_000):
    """把合成事件的 ts_ms 平移到「当前时间 - age_ms」附近，让 days=7 窗口可见。"""
    now = int(time.time() * 1000)
    last = max(int(e["ts_ms"]) for e in events)
    delta = now - int(age_ms) - last
    return [dict(e, ts_ms=int(e["ts_ms"]) + delta) for e in events]


def _make_db_recent(root: Path, *, sids=("s-1",), age_ms=60_000) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    db = sea_schema.connect(root / mcp.DB_FILENAME)
    try:
        for sid in sids:
            events = _recent_events(fx.two_turn_session(sid), age_ms=age_ms)
            sea_ingest.archive(db, fx.batch(sid, events))
            sea_project.project(db, sid)
    finally:
        db.close()
    return root


def _get(port, path, token=None):
    headers = {}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    return _request(port, "GET", path, headers=headers)


def _brief(port, token=BRIEF_TOKEN):
    status, headers, body = _get(port, "/brief", token=token)
    return status, headers, json.loads(body) if body else None


def test_brief_with_token_returns_block_and_is_readonly(tmp_path):
    root = _make_db_recent(tmp_path / "data")
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (data_root, port):
        before = _snapshot(data_root)
        status, headers, payload = _brief(port)
        assert status == 200
        assert headers["Content-Type"] == "application/json"
        assert set(payload) == {"block", "items", "truncated", "count"}
        assert payload["block"].startswith("[记忆之海·最近活动]")
        assert len(payload["block"].splitlines()) > 0
        assert payload["items"] and payload["count"] == len(payload["items"])
        assert payload["truncated"] is False
        # 不泄露路径/库名/SQL
        status, _headers, body = _get(port, "/brief", token=BRIEF_TOKEN)
        text = body.decode("utf-8")
        for bad in (str(data_root), mcp.DB_FILENAME, "SELECT", "sqlite"):
            assert bad not in text
        assert _snapshot(data_root) == before          # 只读
        # 不影响既有端点
        assert _get(port, "/health")[0] == 200
        assert _post_rpc(port, {"jsonrpc": "2.0", "id": 9,
                                "method": "initialize"},
                         token=BRIEF_TOKEN)[0] == 200


def test_brief_without_or_wrong_token_401(tmp_path):
    root = _make_db_recent(tmp_path / "data")
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (_root, port):
        status, headers, body = _get(port, "/brief")
        assert status == 401
        assert headers["WWW-Authenticate"] == "Bearer"
        assert BRIEF_TOKEN.encode() not in body
        assert _get(port, "/brief", token="wrong-token")[0] == 401
        assert _get(port, "/brief", token=BRIEF_TOKEN)[0] == 200


def test_brief_post_and_head_405_allow_get(tmp_path):
    root = _make_db_recent(tmp_path / "data")
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (_root, port):
        auth = {"Authorization": f"Bearer {BRIEF_TOKEN}",
                "Content-Type": "application/json"}
        status, headers, body = _request(port, "POST", "/brief",
                                         body=b"{}", headers=auth)
        assert status == 405
        assert headers["Allow"] == "GET"
        assert body == b""
        status, headers, body = _request(port, "HEAD", "/brief", headers=auth)
        assert status == 405
        assert headers["Allow"] == "GET"
        # 未知路径仍 404
        assert _get(port, "/brief/extra", token=BRIEF_TOKEN)[0] == 404


def test_brief_empty_db_returns_empty_block_200(tmp_path):
    root = tmp_path / "data"
    root.mkdir()
    sea_schema.connect(root / mcp.DB_FILENAME).close()
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (_root, port):
        status, _headers, payload = _brief(port)
        assert status == 200
        assert payload == {"block": "", "items": [], "truncated": False,
                           "count": 0}


def test_brief_missing_db_fail_open_stable_error(tmp_path):
    missing = tmp_path / "nowhere"
    with _server(tmp_path, token=BRIEF_TOKEN, root=missing) as (data_root, port):
        status, _headers, payload = _brief(port)
        assert status == 200
        assert payload["block"] == "" and payload["items"] == []
        assert payload["count"] == 0 and payload["truncated"] is False
        assert payload["error"] == httpf.CODE_BRIEF_UNAVAILABLE
        text = json.dumps(payload, ensure_ascii=False)
        assert str(data_root) not in text and mcp.DB_FILENAME not in text
        assert (data_root / mcp.DB_FILENAME).exists() is False


def test_brief_respects_env_policy(tmp_path, monkeypatch):
    root = _make_db_recent(tmp_path / "data")
    # scope 不可见 → 空块 200
    monkeypatch.setenv("APCA_SCOPES", "team")
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (_root, port):
        status, _headers, payload = _brief(port)
        assert status == 200
        assert payload["block"] == "" and payload["count"] == 0
    # level 不可见 → 空块 200
    monkeypatch.setenv("APCA_SCOPES", "private")
    monkeypatch.setenv("APCA_LEVELS", "opinion")
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (_root, port):
        assert _brief(port)[2]["block"] == ""
    # 可见 → 非空
    monkeypatch.setenv("APCA_LEVELS", "fact")
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (_root, port):
        payload = _brief(port)[2]
        assert payload["block"] != "" and payload["count"] >= 1


def test_brief_truncated_over_item_cap(tmp_path):
    sids = tuple(f"s-{i}" for i in range(1, 11))  # 10 会话 × 1 切片 = 10 行
    root = _make_db_recent(tmp_path / "data", sids=sids)
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (_root, port):
        payload = _brief(port)[2]
        assert payload["truncated"] is True
        assert len(payload["items"]) == 8            # MAX_ITEMS
        assert payload["count"] == 8
        assert len(payload["block"].splitlines()) <= 50


def test_brief_block_within_line_and_byte_budget(tmp_path):
    root = _make_db_recent(tmp_path / "data")
    with _server(tmp_path, token=BRIEF_TOKEN, root=root) as (_root, port):
        block = _brief(port)[2]["block"]
        assert block
        lines = block.splitlines()
        assert 1 < len(lines) <= 50
        assert len(block.encode("utf-8")) <= 4096
        assert lines[0] == "[记忆之海·最近活动]"
        assert "（共 " in lines[-1]
