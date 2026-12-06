# -*- coding: utf-8 -*-
"""F1–F5——重放、冲突、缺口、事务原子性、旧水位不续跑。"""
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_fixtures as fx  # noqa: E402
import sea_schema  # noqa: E402
import sea_ingest  # noqa: E402
from ingest_envelope import ensure_schema as old_ensure  # noqa: E402


def _db() -> sqlite3.Connection:
    return sea_schema.connect()


def test_f1_replay_is_noop():
    db = _db()
    events = fx.two_turn_session()
    sid = "s-1"
    r1 = sea_ingest.archive(db, fx.batch(sid, events))
    assert r1["accepted"] == len(events)
    n_before = db.execute("SELECT COUNT(*) FROM apca_sea_raw_events").fetchone()[0]
    r2 = sea_ingest.archive(db, fx.batch(sid, events))
    assert r2["accepted"] == 0 and r2["duplicates"] == len(events) and r2["replay"]
    assert db.execute("SELECT COUNT(*) FROM apca_sea_raw_events").fetchone()[0] == n_before
    assert sea_ingest.current_through(db, "demo:test:local", sid) == events[-1]["seq"]


def test_f2_same_seq_different_content_rejected():
    db = _db()
    events = fx.two_turn_session()
    sea_ingest.archive(db, fx.batch("s-1", events))
    tampered = [dict(e) for e in events]
    tampered[1] = fx.ev(tampered[1]["seq"], "user/message",
                        [fx.text("被篡改的内容")], source_kind="user")
    with pytest.raises(sea_ingest.SeaError) as ei:
        sea_ingest.archive(db, fx.batch("s-1", tampered))
    assert ei.value.code == "CONTENT_CONFLICT"
    row = db.execute(
        "SELECT b.text FROM apca_sea_raw_blocks b WHERE b.sid='s-1' AND b.seq=? AND b.block_no=0",
        (events[1]["seq"],)).fetchone()
    assert row[0] == "星河那台 UPS 售后到哪一步了？"
    assert sea_ingest.current_through(db, "demo:test:local", "s-1") == events[-1]["seq"]


def test_f3_gap_rejected_and_watermark_untouched():
    db = _db()
    events = [fx.ev(0, "turn/start"),
              fx.ev(1, "user/message", [fx.text("hi")], source_kind="user"),
              fx.ev(3, "turn/end", [], reason_kind="completed")]
    with pytest.raises(sea_ingest.SeaError) as ei:
        sea_ingest.archive(db, fx.batch("s-gap", events))
    assert ei.value.code == "GAP"
    assert ei.value.detail["expected_from"] == 2
    assert sea_ingest.current_through(db, "demo:test:local", "s-gap") == -1
    assert db.execute("SELECT COUNT(*) FROM apca_sea_raw_events").fetchone()[0] == 0


def test_f4_failure_is_atomic():
    db = _db()
    events = [fx.ev(0, "turn/start"),
              fx.ev(1, "user/message", [{"kind": "text", "text": 123}], source_kind="user"),
              fx.ev(2, "turn/end", [], reason_kind="completed")]
    with pytest.raises(sea_ingest.SeaError) as ei:
        sea_ingest.archive(db, fx.batch("s-bad", events))
    assert ei.value.code == "INVALID_BATCH"
    assert db.execute("SELECT COUNT(*) FROM apca_sea_raw_events").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM apca_sea_raw_blocks").fetchone()[0] == 0
    assert sea_ingest.current_through(db, "demo:test:local", "s-bad") == -1


def test_f5_legacy_watermark_not_reused():
    db = _db()
    old_ensure(db)
    db.execute("INSERT INTO apca_ingest_state(session_id, through_seq) VALUES('s-1', 354)")
    db.commit()
    events = fx.two_turn_session()
    sea_ingest.archive(db, fx.batch("s-1", events))
    assert sea_ingest.current_through(db, "demo:test:local", "s-1") == events[-1]["seq"]
    legacy = db.execute(
        "SELECT through_seq FROM apca_ingest_state WHERE session_id='s-1'").fetchone()[0]
    assert legacy == 354  # 旧账本一个字节没动


def test_stale_expected_through_rejected():
    db = _db()
    events = fx.two_turn_session()
    sea_ingest.archive(db, fx.batch("s-1", events))
    with pytest.raises(sea_ingest.SeaError) as ei:
        sea_ingest.archive(db, fx.batch("s-1", [fx.ev(events[-1]["seq"] + 1, "turn/start")],
                                        expected_through=1))
    assert ei.value.code == "STALE_WATERMARK"
    assert ei.value.detail["current"] == events[-1]["seq"]
