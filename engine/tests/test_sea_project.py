# -*- coding: utf-8 -*-
"""F6–F8——块级白名单、长块切分、重放确定性。"""
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_fixtures as fx  # noqa: E402
import sea_schema  # noqa: E402
import sea_ingest  # noqa: E402
import sea_project  # noqa: E402


def _db():
    return sea_schema.connect()


def _ingest(db, sid, events):
    r = sea_ingest.archive(db, fx.batch(sid, events))
    assert r["ok"]
    return r


def _body(db, sid):
    return "\n".join(r[0] for r in db.execute(
        "SELECT text FROM apca_sea_slices WHERE sid=? ORDER BY window_id", (sid,)))


def test_f6_blocks_whitelist():
    db = _db()
    _ingest(db, "s-2", fx.polluted_session("s-2"))
    r = sea_project.project(db, "s-2")
    assert r["slices"] == 1
    body = _body(db, "s-2")
    assert "真实需求：查星河" in body
    assert "查到了：观察期。" in body
    assert "不该进 L2" not in body and "更不该进 L2" not in body
    assert "memory_search" not in body
    members = db.execute(
        "SELECT seq, block_no FROM apca_sea_slice_members ORDER BY ordinal").fetchall()
    assert [(m[0], m[1]) for m in members] == [(1, 0), (2, 1)]


def test_f6b_intermediate_answer_and_tool_not_in_slices():
    db = _db()
    _ingest(db, "s-1", fx.two_turn_session("s-1"))
    sea_project.project(db, "s-1")
    body = _body(db, "s-1")
    assert "还在观察期" in body and "C 版是 21 万" in body
    assert "我先查一下记录。" not in body          # 非最终 assistant 不收
    assert "memory_search 的结果" not in body      # 工具结果不收
    assert "内部推理" not in body                  # reasoning 不收


def test_f7_long_block_split_with_offsets():
    db = _db()
    _ingest(db, "s-3", fx.long_session("s-3", size=3000))
    sea_project.project(db, "s-3")
    rows = db.execute(
        "SELECT ordinal, seq, char_from, char_to FROM apca_sea_slice_members"
        " ORDER BY ordinal").fetchall()
    user_pieces = [tuple(r) for r in rows if r[1] == 1]
    assert [(p[2], p[3]) for p in user_pieces] == [(0, 2000), (2000, 3000)]
    body = _body(db, "s-3")
    assert "字" * 3000 in body and len(body) == 3000 + 1 + len("已记下。")


def test_f8_rebuild_is_deterministic():
    db = _db()
    _ingest(db, "s-1", fx.two_turn_session("s-1"))
    first = sea_project.project(db, "s-1")
    sig1 = db.execute(
        "SELECT slice_id, chunk_hash FROM apca_sea_slices ORDER BY slice_id").fetchall()
    second = sea_project.project(db, "s-1", rebuild=True)
    sig2 = db.execute(
        "SELECT slice_id, chunk_hash FROM apca_sea_slices ORDER BY slice_id").fetchall()
    assert first["slice_ids"] == second["slice_ids"]
    assert [tuple(r) for r in sig1] == [tuple(r) for r in sig2]
    assert db.execute("SELECT COUNT(*) FROM apca_sea_slices").fetchone()[0] == 1


def test_windows_split_at_four_turns():
    db = _db()
    events: list[dict] = []
    seq = 0
    for i in range(5):
        evs, seq = fx.turn(seq, f"问题{i}", f"回答{i}")
        events.extend(evs)
    _ingest(db, "s-5", events)
    r = sea_project.project(db, "s-5")
    assert r["slices"] == 2
    sizes = [row[0] for row in db.execute(
        "SELECT COUNT(*) FROM apca_sea_slice_members m"
        " JOIN apca_sea_slices s ON s.slice_id=m.slice_id"
        " GROUP BY s.slice_id ORDER BY s.window_id")]
    assert sizes == [8, 2]  # 4 个回合 × 2 块；尾窗 1 回合 × 2 块
