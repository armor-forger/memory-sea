# -*- coding: utf-8 -*-
"""schema 幂等、外键、旧表不动。"""
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_schema  # noqa: E402
from ingest_envelope import ensure_schema as old_ensure  # noqa: E402


def _tables(db) -> list[str]:
    return sorted(r[0] for r in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"))


def test_ensure_is_idempotent():
    db = sqlite3.connect(":memory:")
    sea_schema.ensure(db)
    first = _tables(db)
    sea_schema.ensure(db)
    assert _tables(db) == first
    assert sea_schema.schema_version(db) == sea_schema.SCHEMA_VERSION


def test_old_m1_tables_untouched():
    db = sqlite3.connect(":memory:")
    old_ensure(db)
    old_tables = set(_tables(db))
    sea_schema.ensure(db)
    assert old_tables.issubset(set(_tables(db)))
    # 旧表结构一列不改
    before = [tuple(r) for r in db.execute("PRAGMA table_info(apca_envelopes)")]
    sea_schema.ensure(db)
    after = [tuple(r) for r in db.execute("PRAGMA table_info(apca_envelopes)")]
    assert before == after


def test_foreign_keys_enforced():
    db = sea_schema.connect()
    assert db.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    try:
        db.execute(
            "INSERT INTO apca_sea_raw_blocks(sid,seq,block_no,kind,text,sha256)"
            " VALUES('nope',0,0,'text','x','0')")
        db.commit()
        raise AssertionError("应按外键拒绝")
    except sqlite3.IntegrityError:
        pass
