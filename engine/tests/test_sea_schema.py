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


def test_entity_model_tables_added(tmp_path):
    """E 层新增表存在；旧表集合与列都不因新增而变。"""
    path = tmp_path / "schema.db"
    db = sqlite3.connect(path)
    try:
        old_ensure(db)
        old_tables = set(_tables(db))
        old_cols = [tuple(r) for r in db.execute("PRAGMA table_info(apca_envelopes)")]
        sea_schema.ensure(db)
        tables = set(_tables(db))
        assert old_tables <= tables
        assert [tuple(r) for r in db.execute("PRAGMA table_info(apca_envelopes)")] == old_cols
        assert {
            "apca_sea_entities",
            "apca_sea_entity_aliases",
            "apca_sea_entity_attrs",
            "apca_sea_event_tags",
            "apca_sea_event_participants",
        } <= tables
    finally:
        db.close()


def test_entity_indexes_added(tmp_path):
    """E 层索引/部分唯一索引存在，且不重复建（幂等）。"""
    db = sqlite3.connect(tmp_path / "idx.db")
    try:
        sea_schema.ensure(db)
        first = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='index'")}
        sea_schema.ensure(db)
        second = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='index'")}
        assert first == second
        assert {
            "idx_sea_entities_scope_canonical",
            "idx_sea_entity_attrs_kv",
            "idx_sea_event_tags_tag_event",
            "idx_sea_participants_entity_event",
            "idx_sea_event_participants_event",
            "uq_sea_event_tags_one_primary",
        } <= second
    finally:
        db.close()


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
