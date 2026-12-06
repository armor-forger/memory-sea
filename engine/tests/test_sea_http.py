# -*- coding: utf-8 -*-
"""v2 路由：/ingest/v2/batch、/ingest/v2/state 与 /ingest/v2/flush。

只走 IngestApp.handle（tmp_path 实验库），不启动端口、不碰网络。
覆盖：成功入库推进水位 / 无 token 401 / 同 seq 异内容 409 且旧文不变 /
GET state 返回 through_seq；另验 GAP→409、缺参→400、旧 /ingest/raw 响应不变。
自动投影：两回合批不切碎窗、flush 落尾窗且 SeaQuery 立即可检索；四回合批
自动出一片；投影抛异常时入库仍 200 且水位推进（只记一行 stderr）。
"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_fixtures as fx  # noqa: E402
import sea_ingest  # noqa: E402
import sea_project  # noqa: E402
import sea_query  # noqa: E402
from ingest_http import IngestApp  # noqa: E402

TOKEN = "tok-sea-http"
SOURCE_ID = "demo:test:local"


@pytest.fixture()
def app(tmp_path):
    a = IngestApp(tmp_path / "root", {TOKEN})
    yield a
    a.close()


def _post(app, path, payload, token=TOKEN):
    return app.handle("POST", path, {}, json.dumps(payload).encode("utf-8"), token)


def _get(app, path, query, token=TOKEN):
    return app.handle("GET", path, query, b"", token)


def _flush(app, sid, token=TOKEN):
    return app.handle("POST", "/ingest/v2/flush", {"sid": [sid]}, b"", token)


def _count(app, table, where="1=1", args=()):
    return app.db.execute(
        f"SELECT COUNT(*) FROM {table} WHERE {where}", args).fetchone()[0]


def test_v2_batch_ingests_and_advances_watermark(app):
    events = fx.two_turn_session()
    status, body = _post(app, "/ingest/v2/batch", fx.batch("s-1", events))

    assert status == 200
    assert body["ok"] is True
    assert body["accepted"] == len(events)
    assert body["through_seq"] == events[-1]["seq"]
    assert body["turns"] == 2
    assert _count(app, "apca_sea_raw_events", "sid=?", ("s-1",)) == len(events)
    assert _count(app, "apca_sea_raw_blocks", "sid=? AND text=?",
                  ("s-1", "星河那台 UPS 售后到哪一步了？")) == 1
    assert sea_ingest.current_through(app.db, SOURCE_ID, "s-1") == events[-1]["seq"]


def test_v2_batch_replay_is_noop(app):
    """回归：HTTP 壳的连接是 tuple row_factory，重放分支不能按字典键取值。"""
    events = fx.two_turn_session()
    first = _post(app, "/ingest/v2/batch", fx.batch("s-1", events))
    second = _post(app, "/ingest/v2/batch", fx.batch("s-1", events))
    assert first[0] == 200 and first[1]["accepted"] == len(events)
    assert second[0] == 200 and second[1]["accepted"] == 0
    assert second[1]["duplicates"] == len(events)
    assert _count(app, "apca_sea_raw_events", "sid=?", ("s-1",)) == len(events)


def test_v2_batch_without_token_is_401(app):
    events = fx.two_turn_session()
    status, body = _post(app, "/ingest/v2/batch", fx.batch("s-1", events), token=None)

    assert status == 401
    assert body == {"ok": False, "error": "UNAUTHORIZED"}
    assert _count(app, "apca_sea_raw_events") == 0


def test_v2_same_seq_different_content_conflict_keeps_old(app):
    events = fx.two_turn_session()
    _post(app, "/ingest/v2/batch", fx.batch("s-1", events))

    tampered = [dict(e) for e in events]
    tampered[1] = fx.ev(1, "user/message", [fx.text("被篡改的内容")],
                        source_kind="user")
    status, body = _post(app, "/ingest/v2/batch", fx.batch("s-1", tampered))

    assert status == 409
    assert set(body) == {"ok", "error", "message"}  # 不回 traceback/正文
    assert body["ok"] is False and body["error"] == "CONTENT_CONFLICT"
    row = app.db.execute(
        "SELECT text FROM apca_sea_raw_blocks"
        " WHERE sid='s-1' AND seq=1 AND block_no=0").fetchone()
    assert row[0] == "星河那台 UPS 售后到哪一步了？"
    assert sea_ingest.current_through(app.db, SOURCE_ID, "s-1") == events[-1]["seq"]


def test_v2_state_returns_through_seq(app):
    events = fx.two_turn_session()
    _post(app, "/ingest/v2/batch", fx.batch("s-1", events))

    status, body = _get(app, "/ingest/v2/state",
                        {"source_id": [SOURCE_ID], "sid": ["s-1"]})

    assert status == 200
    assert body["ok"] is True
    assert body["source_id"] == SOURCE_ID and body["sid"] == "s-1"
    assert body["through_seq"] == events[-1]["seq"]


def test_v2_state_unknown_sid_is_minus_one(app):
    status, body = _get(app, "/ingest/v2/state",
                        {"source_id": [SOURCE_ID], "sid": ["never-seen"]})

    assert status == 200
    assert body["through_seq"] == -1


def test_v2_state_requires_source_and_sid(app):
    status, body = _get(app, "/ingest/v2/state", {"sid": ["s-1"]})

    assert status == 400
    assert body["error"] == "INVALID_BATCH"


def test_v2_gap_maps_409(app):
    events = [fx.ev(0, "turn/start"),
              fx.ev(1, "user/message", [fx.text("hi")], source_kind="user"),
              fx.ev(3, "turn/end", [], reason_kind="completed")]
    status, body = _post(app, "/ingest/v2/batch", fx.batch("s-gap", events))

    assert status == 409
    assert body["error"] == "GAP"
    assert _count(app, "apca_sea_raw_events") == 0


def test_old_raw_route_response_unchanged(app):
    payload = {
        "schema": "apca.ingest.raw/1",
        "source": {"framework": "dsh", "version": "0.1.0"},
        "session": {"session_id": "s-old"},
        "batch": {"items": [{
            "session_id": "s-old", "seq": 0, "type": "user/message", "ts": 1,
            "content_text": "hi",
            "content_blocks": [{"type": "text", "text": "hi"}]}]},
    }
    status, body = _post(app, "/ingest/raw", payload)

    assert status == 200
    assert body["ok"] is True
    assert body["accepted"]["count"] == 1
    assert body["watermark"]["through_seq"] == 0


# ---------- 入库后自动投影 / flush 尾窗 ----------

def _four_turn_session(sid="s-4"):
    """四个完成回合：同分区连续 4 段，正好凑满一个投影窗口（无需 flush）。"""
    events, nxt = [], 0
    for i in range(4):
        part, nxt = fx.turn(nxt, f"第{i}问", f"第{i}答")
        events += part
    return events


def test_v2_batch_two_turns_defers_slice_until_flush(app):
    events = fx.two_turn_session()
    status, body = _post(app, "/ingest/v2/batch", fx.batch("s-1", events))

    assert status == 200 and body["accepted"] == len(events)
    assert body["slices"] == 0  # 尾窗只有 2 段：不 flush 不落盘，避免碎窗
    assert _count(app, "apca_sea_slices", "sid=?", ("s-1",)) == 0

    status, body = _flush(app, "s-1")
    assert status == 200
    assert body == {"ok": True, "sid": "s-1", "slices": 1, "turns_projected": 2}
    assert _count(app, "apca_sea_slices", "sid=?", ("s-1",)) == 1

    # 修掉"写完查不到"：只读查询层立刻检索到 flush 出的切片与可展开 ref。
    ro = sea_query.open_readonly(app.root / "mcv.db")
    try:
        q = sea_query.SeaQuery(ro, sea_query.Policy(
            caller="owner", scopes=frozenset({"private"}),
            levels=frozenset({"fact"})))
        found = q.memory_search(query="星河")
    finally:
        ro.close()
    assert found["locked"] is True and len(found["matches"]) == 1
    assert "星河" in found["matches"][0]["one_line"]
    assert found["matches"][0]["ref"].startswith("r1.")


def test_v2_flush_unknown_sid_is_empty_200(app):
    status, body = _flush(app, "never-seen")
    assert status == 200
    assert body == {"ok": True, "sid": "never-seen",
                    "slices": 0, "turns_projected": 0}
    assert _count(app, "apca_sea_slices") == 0

    status, body = app.handle("POST", "/ingest/v2/flush", {}, b"", TOKEN)
    assert status == 400 and body["error"] == "INVALID_BATCH"


def test_v2_batch_full_window_projects_without_flush(app):
    events = _four_turn_session()
    status, body = _post(app, "/ingest/v2/batch", fx.batch("s-4", events))

    assert status == 200 and body["accepted"] == len(events)
    assert body["turns"] == 4
    assert body["slices"] == 1  # 满 4 回合窗口：入库即出片，无需 flush
    assert _count(app, "apca_sea_slices", "sid=?", ("s-4",)) == 1
    assert app.db.execute(
        "SELECT COUNT(*) FROM apca_sea_turns"
        " WHERE sid='s-4' AND projected_version='p1'").fetchone()[0] == 4

    # 已投影回合不会重复切片：再 flush 只补尾窗，这里为空操作。
    status, body = _flush(app, "s-4")
    assert status == 200 and body["slices"] == 0 and body["turns_projected"] == 0
    assert _count(app, "apca_sea_slices", "sid=?", ("s-4",)) == 1


def test_v2_projection_failure_keeps_ingest_ok(app, monkeypatch, capsys):
    events = _four_turn_session()

    def boom(*args, **kwargs):
        raise RuntimeError("模拟投影故障")

    monkeypatch.setattr(sea_project, "project", boom)  # 与 ingest_http 同一模块对象
    status, body = _post(app, "/ingest/v2/batch", fx.batch("s-boom", events))

    assert status == 200 and body["ok"] is True
    assert body["accepted"] == len(events)
    assert body["through_seq"] == events[-1]["seq"]
    assert body["slices"] == 0  # 投影失败只影响 slices，不影响入库
    assert _count(app, "apca_sea_raw_events", "sid=?", ("s-boom",)) == len(events)
    assert sea_ingest.current_through(app.db, SOURCE_ID, "s-boom") == events[-1]["seq"]
    err_lines = [ln for ln in capsys.readouterr().err.splitlines() if ln.strip()]
    assert len(err_lines) == 1 and "project failed" in err_lines[0]
    assert "Traceback" not in err_lines[0]
