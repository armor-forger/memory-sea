# -*- coding: utf-8 -*-
"""E 层：实体/别名/属性/标签/参与 schema 与查询（合成数据、tmp_path，不读真实库）。"""
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_entities as se  # noqa: E402
import sea_schema  # noqa: E402
from ingest_envelope import ensure_schema as old_ensure  # noqa: E402

SCOPE = "private"
OTHER = "project:P1"

ENTITY_TABLES = {
    "apca_sea_entities",
    "apca_sea_entity_aliases",
    "apca_sea_entity_attrs",
    "apca_sea_event_tags",
    "apca_sea_event_participants",
}
NAMED_INDEXES = {
    "idx_sea_entities_scope_canonical",
    "uq_sea_event_tags_one_primary",
    "idx_sea_event_tags_tag_event",
    "idx_sea_participants_entity_event",
    "idx_sea_event_participants_event",
    "idx_sea_entity_attrs_kv",
}


@pytest.fixture()
def db(tmp_path):
    conn = sea_schema.connect(tmp_path / "sea.db")
    yield conn
    conn.close()


def _tables(db) -> set[str]:
    return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def _indexes(db) -> set[str]:
    return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='index'")}


def _shell(db, event_id, scope=SCOPE, ts=1000):
    db.execute(
        "INSERT INTO apca_sea_shells(event_id,scope_id,level,start_ts,created_at,updated_at)"
        " VALUES(?,?,'fact',?,1.0,1.0)", (event_id, scope, ts))
    db.commit()


# ------------------------------------------------------------------ schema

def test_ensure_idempotent_and_new_tables_present(db):
    tables = _tables(db)
    assert ENTITY_TABLES <= tables
    sea_schema.ensure(db)
    sea_schema.ensure(db)
    assert _tables(db) == tables
    assert sea_schema.schema_version(db) == sea_schema.SCHEMA_VERSION


def test_named_indexes_and_fk_present(db):
    assert NAMED_INDEXES <= _indexes(db)
    # 部分唯一索引：只约束 primary
    sql = db.execute(
        "SELECT sql FROM sqlite_master WHERE name='uq_sea_event_tags_one_primary'"
    ).fetchone()[0]
    assert "role = 'primary'" in sql
    for table in ("apca_sea_entity_attrs", "apca_sea_event_tags",
                  "apca_sea_event_participants", "apca_sea_entity_aliases"):
        assert db.execute(f"PRAGMA foreign_key_list({table})").fetchall(), table
    # 外键真的生效（entity_attrs → entities）
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO apca_sea_entity_attrs(entity_id,key,value_norm,valid_from,"
            " scope_id) VALUES('ghost','phone','1',1.0,?)", (SCOPE,))
        db.commit()


def test_primary_tag_unique_index_enforced_by_db(db):
    _shell(db, "ev-1")
    db.execute(
        "INSERT INTO apca_sea_event_tags(event_id,tag,role) VALUES('ev-1','t1','primary')")
    db.commit()
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "INSERT INTO apca_sea_event_tags(event_id,tag,role)"
            " VALUES('ev-1','t2','primary')")
        db.commit()


def test_old_m1_tables_unaffected(tmp_path):
    path = tmp_path / "old.db"
    old = sqlite3.connect(path)
    try:
        old_ensure(old)
        old_tables = {r[0] for r in old.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        old_cols = [tuple(r) for r in old.execute("PRAGMA table_info(apca_envelopes)")]
        sea_schema.ensure(old)
        assert old_tables <= {r[0] for r in old.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        assert [tuple(r) for r in old.execute("PRAGMA table_info(apca_envelopes)")] == old_cols
        assert ENTITY_TABLES <= {r[0] for r in old.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
    finally:
        old.close()


# ------------------------------------------------------------------ 实体/别名

def test_upsert_entity_idempotent_and_scoped(db):
    a1 = se.upsert_entity(db, "星河公司", "org", SCOPE)
    a2 = se.upsert_entity(db, "  星河公司  ", "org", SCOPE)
    assert a1 == a2
    assert db.execute("SELECT COUNT(*) FROM apca_sea_entities").fetchone()[0] == 1
    # 同规范名、不同 scope 是两个实体
    b = se.upsert_entity(db, "星河公司", "org", OTHER)
    assert b != a1
    assert se.get_entity(db, a1, SCOPE)["canonical"] == "星河公司"
    assert se.get_entity(db, a1, OTHER) is None


def test_alias_unique_scope_and_resolution(db):
    a = se.upsert_entity(db, "星河公司", "org", SCOPE)
    b = se.upsert_entity(db, "银河公司", "org", SCOPE)
    se.add_alias(db, a, "星河")
    se.add_alias(db, a, "星河")  # 幂等
    assert se.resolve_entity(db, "星河", SCOPE) == a
    with pytest.raises(se.EntityError) as ei:
        se.add_alias(db, b, "星河")
    assert ei.value.code == se.ENTITY_CONFLICT
    # 不同 scope 允许同名别名
    c = se.upsert_entity(db, "星河公司", "org", OTHER)
    se.add_alias(db, c, "星河", OTHER)
    assert se.resolve_entity(db, "星河", OTHER) == c
    assert se.resolve_entity(db, "星河", SCOPE) == a


# ------------------------------------------------------------------ 属性版本

def test_attr_new_value_supersedes_and_keeps_history(db):
    e = se.upsert_entity(db, "阿明", "person", SCOPE)
    first = se.set_attr(db, e, "phone", "138-0013-8000", value_type="phone")
    assert first["created"] is True
    second = se.set_attr(db, e, "phone", "13900000000", value_type="phone",
                         evidence_ref="r1-abc")
    assert second["created"] is True
    rows = db.execute(
        "SELECT value_norm, value_raw, status, valid_from, valid_to"
        " FROM apca_sea_entity_attrs WHERE entity_id=? AND key='phone'"
        " ORDER BY valid_from", (e,)).fetchall()
    assert len(rows) == 2  # 历史保留
    assert rows[0]["status"] == "superseded" and rows[0]["valid_to"] is not None
    assert rows[0]["value_norm"] == "13800138000"
    assert rows[1]["status"] == "current" and rows[1]["valid_to"] is None
    assert rows[1]["value_norm"] == "13900000000"
    # 同值再写：幂等，不产生新版本
    third = se.set_attr(db, e, "phone", "139 0000 0000", value_type="phone")
    assert third["created"] is False
    assert third["valid_from"] == second["valid_from"]
    assert db.execute("SELECT COUNT(*) FROM apca_sea_entity_attrs").fetchone()[0] == 2


def test_attr_scope_isolation(db):
    e = se.upsert_entity(db, "阿明", "person", SCOPE)
    with pytest.raises(se.EntityError) as ei:
        se.set_attr(db, e, "phone", "13800138000", value_type="phone", scope_id=OTHER)
    assert ei.value.code == se.ENTITY_NOT_FOUND
    se.set_attr(db, e, "phone", "13800138000", value_type="phone")
    assert se.candidates_by_attr(db, "phone", "13800138000", OTHER) == []


# ------------------------------------------------------------------ 候选

def test_candidates_by_phone_and_address(db):
    a = se.upsert_entity(db, "阿明", "person", SCOPE)
    b = se.upsert_entity(db, "阿亮", "person", SCOPE)
    se.set_attr(db, a, "phone", "138-0013-8000", value_type="phone")
    se.set_attr(db, b, "phone", "13800138000", value_type="phone")
    cands = se.candidates_by_attr(db, "phone", "138 0013 8000", SCOPE)
    assert {c["entity_id"] for c in cands} == {a, b}
    # 不同电话不命中
    assert se.candidates_by_attr(db, "phone", "13700000000", SCOPE) == []
    # 地址按去空白归一化
    se.set_attr(db, a, "addr", "江城 厂区", value_type="address")
    se.set_attr(db, b, "addr", "江城厂区", value_type="address")
    addr = se.candidates_by_attr(db, "addr", "江城厂区", SCOPE)
    assert {c["entity_id"] for c in addr} == {a, b}


# ------------------------------------------------------------------ 标签

def test_primary_tag_conflict(db):
    _shell(db, "ev-1")
    se.add_tag(db, "ev-1", "项目", role="primary", source="manual")
    se.add_tag(db, "ev-1", "项目", role="primary")  # 同 tag 幂等
    with pytest.raises(se.EntityError) as ei:
        se.add_tag(db, "ev-1", "投诉", role="primary")
    assert ei.value.code == se.ENTITY_CONFLICT
    # secondary 可以多个，且 primary 仍只有一个
    se.add_tag(db, "ev-1", "来电", role="secondary")
    se.add_tag(db, "ev-1", "加急", role="secondary")
    roles = {r[0] for r in db.execute(
        "SELECT role FROM apca_sea_event_tags WHERE event_id='ev-1'")}
    assert roles == {"primary", "secondary"}
    assert db.execute(
        "SELECT COUNT(*) FROM apca_sea_event_tags"
        " WHERE event_id='ev-1' AND role='primary'").fetchone()[0] == 1


def test_tag_requires_existing_shell(db):
    with pytest.raises(se.EntityError) as ei:
        se.add_tag(db, "missing", "项目")
    assert ei.value.code == se.EVENT_NOT_FOUND


# ------------------------------------------------------------------ 参与/时间线/共现

def test_link_event_cross_scope_rejected(db):
    a = se.upsert_entity(db, "阿明", "person", SCOPE)
    _shell(db, "ev-1", scope=SCOPE)
    out = se.link_event(db, "ev-1", a, role="subject", modality="call")
    assert out["scope_id"] == SCOPE
    with pytest.raises(se.EntityError) as ei:
        se.link_event(db, "ev-1", a, scope_id=OTHER)
    assert ei.value.code == se.EVENT_NOT_FOUND
    # 实体与贝不同 scope → 冲突
    c = se.upsert_entity(db, "阿明", "person", OTHER)
    with pytest.raises(se.EntityError) as ei2:
        se.link_event(db, "ev-1", c)
    assert ei2.value.code == se.ENTITY_CONFLICT


def test_timeline_empty_shells_returns_empty(db):
    e = se.upsert_entity(db, "阿明", "person", SCOPE)
    assert se.entity_timeline(db, e, SCOPE) == []
    assert se.entity_timeline(db, "不存在的人", SCOPE) == []


def test_timeline_order_scope_and_limit(db):
    a = se.upsert_entity(db, "阿明", "person", SCOPE)
    _shell(db, "ev-late", ts=300)
    _shell(db, "ev-early", ts=100)
    _shell(db, "ev-other", scope=OTHER, ts=200)
    se.link_event(db, "ev-late", a)
    se.link_event(db, "ev-early", a)
    b_other = se.upsert_entity(db, "阿明", "person", OTHER)
    se.link_event(db, "ev-other", b_other)
    got = se.entity_timeline(db, a, SCOPE)
    assert [x["event_id"] for x in got] == ["ev-early", "ev-late"]
    assert se.entity_timeline(db, a, SCOPE, limit=1)[0]["event_id"] == "ev-early"
    # 跨 scope 不串
    assert [x["event_id"] for x in se.entity_timeline(db, b_other, OTHER)] == ["ev-other"]
    assert se.entity_timeline(db, b_other, SCOPE) == []


def test_cooccur_counts_with_scope(db):
    a = se.upsert_entity(db, "阿明", "person", SCOPE)
    b = se.upsert_entity(db, "阿亮", "person", SCOPE)
    c = se.upsert_entity(db, "阿伟", "person", SCOPE)
    for ev in ("e1", "e2", "e3"):
        _shell(db, ev)
    se.link_event(db, "e1", a)
    se.link_event(db, "e1", b)
    se.link_event(db, "e2", a)
    se.link_event(db, "e2", b)
    se.link_event(db, "e3", a)
    se.link_event(db, "e3", c)
    got = se.cooccur(db, a, SCOPE)
    assert [x["canonical"] for x in got] == ["阿亮", "阿伟"]
    assert [x["count"] for x in got] == [2, 1]
    assert len(se.cooccur(db, a, SCOPE, limit=1)) == 1
    # 跨 scope：实体在 OTHER 里查不到任何共现
    assert se.cooccur(db, a, OTHER) == []


def test_readonly_queries_do_not_write(db):
    a = se.upsert_entity(db, "阿明", "person", SCOPE)
    b = se.upsert_entity(db, "阿亮", "person", SCOPE)
    _shell(db, "e1")
    se.link_event(db, "e1", a)
    se.link_event(db, "e1", b)
    se.set_attr(db, a, "phone", "13800138000", value_type="phone")
    before = db.total_changes
    se.resolve_entity(db, "阿明", SCOPE)
    se.get_entity(db, a, SCOPE)
    se.candidates_by_attr(db, "phone", "13800138000", SCOPE)
    se.entity_timeline(db, a, SCOPE)
    se.cooccur(db, a, SCOPE)
    assert db.total_changes == before
    assert db.in_transaction is False
