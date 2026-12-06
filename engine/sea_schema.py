# -*- coding: utf-8 -*-
"""记忆之海 v1.1 · L1/L2/L3 schema。

只建 apca_sea_* 新表，不改旧 apca_* 四表。逻辑口径见
docs/OVERVIEW.md。

设计要点：
- 原文与派生分离：raw_* 是证据，slices/turns 是可重建投影。
- 水位按 (source_id, sid) 单设，绝不复用旧 apca_ingest_state.through_seq。
- 所有 DELETE 依赖显式路径，不设级联删除到证据表。
- 实体层（E）只新增 `apca_sea_entities` / `_entity_aliases` / `_entity_attrs`
  / `_event_tags` / `_event_participants` 五表与索引，**不建边表**、不改旧表；
  白名单外的新增一律走 `CREATE ... IF NOT EXISTS`，旧库可直接打开并补齐。
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA_VERSION = "1"

DDL = """
CREATE TABLE IF NOT EXISTS apca_sea_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS apca_sea_sources (
    source_id       TEXT PRIMARY KEY,
    framework       TEXT NOT NULL,
    fw_version      TEXT,
    format_version  INTEGER,
    adapter_version TEXT,
    created_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS apca_sea_raw_events (
    sid           TEXT NOT NULL,
    seq           INTEGER NOT NULL,
    source_id     TEXT NOT NULL,
    ts_ms         INTEGER NOT NULL,
    type          TEXT NOT NULL,
    kind          TEXT NOT NULL,
    final         INTEGER NOT NULL DEFAULT 0,
    native_hash   TEXT NOT NULL,
    raw_pointer   TEXT NOT NULL,
    surface_op    TEXT,
    source_seqs   TEXT NOT NULL DEFAULT '[]',
    scope_id      TEXT NOT NULL DEFAULT 'private',
    level         TEXT NOT NULL DEFAULT 'fact',
    group_id      TEXT,
    archived_at   REAL NOT NULL,
    PRIMARY KEY (sid, seq),
    FOREIGN KEY (source_id) REFERENCES apca_sea_sources(source_id)
);
CREATE INDEX IF NOT EXISTS idx_sea_raw_ts ON apca_sea_raw_events(sid, ts_ms);

CREATE TABLE IF NOT EXISTS apca_sea_raw_blocks (
    sid       TEXT NOT NULL,
    seq       INTEGER NOT NULL,
    block_no  INTEGER NOT NULL,
    kind      TEXT NOT NULL,
    text      TEXT,
    sha256    TEXT NOT NULL,
    PRIMARY KEY (sid, seq, block_no),
    FOREIGN KEY (sid, seq) REFERENCES apca_sea_raw_events(sid, seq)
);

CREATE TABLE IF NOT EXISTS apca_sea_turns (
    turn_id      TEXT PRIMARY KEY,
    sid          TEXT NOT NULL,
    start_seq    INTEGER NOT NULL,
    end_seq      INTEGER,
    end_kind     TEXT,
    completeness TEXT NOT NULL DEFAULT 'closed',  -- closed | open | partial
    counts       TEXT NOT NULL DEFAULT '{}',
    tool_rollup  TEXT NOT NULL DEFAULT '{}',
    projected_version TEXT,
    created_at   REAL NOT NULL,
    UNIQUE (sid, start_seq)
);
CREATE INDEX IF NOT EXISTS idx_sea_turns_sid ON apca_sea_turns(sid, start_seq);

CREATE TABLE IF NOT EXISTS apca_sea_state_v2 (
    source_id  TEXT NOT NULL,
    sid        TEXT NOT NULL,
    through_seq INTEGER NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (source_id, sid),
    FOREIGN KEY (source_id) REFERENCES apca_sea_sources(source_id)
);

CREATE TABLE IF NOT EXISTS apca_sea_slices (
    slice_id           TEXT PRIMARY KEY,
    sid                TEXT NOT NULL,
    window_id          TEXT NOT NULL,
    scope_id           TEXT NOT NULL,
    level              TEXT NOT NULL,
    group_id           TEXT,
    text               TEXT NOT NULL,
    chunk_hash         TEXT NOT NULL,
    projection_version TEXT NOT NULL,
    status             TEXT NOT NULL DEFAULT 'active',
    ts_start           INTEGER,
    ts_end             INTEGER,
    created_at         REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sea_slices_sid ON apca_sea_slices(sid, status);

CREATE TABLE IF NOT EXISTS apca_sea_slice_members (
    slice_id  TEXT NOT NULL,
    ordinal   INTEGER NOT NULL,
    sid       TEXT NOT NULL,
    seq       INTEGER NOT NULL,
    block_no  INTEGER NOT NULL,
    char_from INTEGER NOT NULL,
    char_to   INTEGER NOT NULL,
    PRIMARY KEY (slice_id, ordinal),
    FOREIGN KEY (slice_id) REFERENCES apca_sea_slices(slice_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_sea_members_src ON apca_sea_slice_members(sid, seq);

-- 以下为 C4/C5 预留：ref 由服务端分配，不存路径/URL。
CREATE TABLE IF NOT EXISTS apca_sea_evidence (
    ref       TEXT PRIMARY KEY,
    sid       TEXT NOT NULL,
    seq       INTEGER NOT NULL,
    block_no  INTEGER NOT NULL,
    char_from INTEGER NOT NULL,
    char_to   INTEGER NOT NULL,
    scope_id  TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS apca_sea_shells (
    event_id    TEXT PRIMARY KEY,
    domain_id   TEXT,
    thread      TEXT,
    scope_id    TEXT NOT NULL,
    level       TEXT NOT NULL,
    group_id    TEXT,
    start_ref   TEXT,
    end_ref     TEXT,
    start_ts    INTEGER,
    end_ts      INTEGER,
    business_status TEXT,
    record_state TEXT NOT NULL DEFAULT 'current',
    version     INTEGER NOT NULL DEFAULT 1,
    supersedes_event_id TEXT,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS apca_sea_facts (
    fact_id     TEXT PRIMARY KEY,
    event_id    TEXT NOT NULL,
    subject     TEXT NOT NULL,
    predicate   TEXT NOT NULL,
    object      TEXT,
    polarity    TEXT,
    qualifiers  TEXT,
    scope_id    TEXT NOT NULL,
    level       TEXT NOT NULL,
    valid_from  INTEGER,
    valid_to    INTEGER,
    record_state TEXT NOT NULL DEFAULT 'current',
    supersedes_fact_id TEXT,
    actor       TEXT,
    created_at  REAL NOT NULL,
    FOREIGN KEY (event_id) REFERENCES apca_sea_shells(event_id)
);

CREATE TABLE IF NOT EXISTS apca_sea_fact_evidence (
    fact_id TEXT NOT NULL,
    ref     TEXT NOT NULL,
    PRIMARY KEY (fact_id, ref),
    FOREIGN KEY (fact_id) REFERENCES apca_sea_facts(fact_id)
);

CREATE TABLE IF NOT EXISTS apca_sea_decisions (
    decision_id TEXT PRIMARY KEY,
    kind        TEXT NOT NULL,          -- approve | revoke | domain_move | fact_merge
    payload     TEXT NOT NULL,
    actor       TEXT NOT NULL,
    created_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS apca_sea_jobs (
    job_key    TEXT PRIMARY KEY,
    kind       TEXT NOT NULL,
    payload    TEXT NOT NULL,
    state      TEXT NOT NULL DEFAULT 'pending',  -- pending|running|done|manual
    attempt    INTEGER NOT NULL DEFAULT 0,
    lease_until REAL,
    lease_token TEXT,
    last_code  TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sea_jobs_state ON apca_sea_jobs(state, lease_until);

-- 以下为实体/属性/标签/参与（E 层）预留，不建边表（关系靠关联表 + SQL 过滤）。
-- entity alias/attr 的 scope_id 与 entities.scope_id 一致；跨 scope 不得写。
CREATE TABLE IF NOT EXISTS apca_sea_entities (
    entity_id   TEXT PRIMARY KEY,
    canonical   TEXT NOT NULL,
    type        TEXT NOT NULL,
    scope_id    TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'active',   -- active | merged | archived
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL,
    UNIQUE (scope_id, canonical)
);
CREATE INDEX IF NOT EXISTS idx_sea_entities_scope_canonical
    ON apca_sea_entities(scope_id, canonical);

CREATE TABLE IF NOT EXISTS apca_sea_entity_aliases (
    alias       TEXT NOT NULL,
    entity_id   TEXT NOT NULL,
    scope_id    TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'active',   -- active | rejected
    confidence  REAL NOT NULL DEFAULT 1.0,
    PRIMARY KEY (alias, scope_id),
    FOREIGN KEY (entity_id) REFERENCES apca_sea_entities(entity_id)
);
CREATE INDEX IF NOT EXISTS idx_sea_entity_aliases_entity
    ON apca_sea_entity_aliases(entity_id);

CREATE TABLE IF NOT EXISTS apca_sea_entity_attrs (
    entity_id    TEXT NOT NULL,
    key          TEXT NOT NULL,
    value_norm   TEXT NOT NULL,
    value_raw    TEXT,
    value_type   TEXT NOT NULL DEFAULT 'text',    -- text | phone | address | ...
    valid_from   REAL NOT NULL,
    valid_to     REAL,
    evidence_ref TEXT,
    scope_id     TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'current', -- current | superseded
    PRIMARY KEY (entity_id, key, valid_from),
    FOREIGN KEY (entity_id) REFERENCES apca_sea_entities(entity_id)
);
CREATE INDEX IF NOT EXISTS idx_sea_entity_attrs_kv
    ON apca_sea_entity_attrs(key, value_norm);
CREATE INDEX IF NOT EXISTS idx_sea_entity_attrs_scope
    ON apca_sea_entity_attrs(scope_id, key);

CREATE TABLE IF NOT EXISTS apca_sea_event_tags (
    event_id   TEXT NOT NULL,
    tag        TEXT NOT NULL,
    role       TEXT NOT NULL DEFAULT 'secondary', -- primary | secondary
    source     TEXT,
    confidence REAL NOT NULL DEFAULT 1.0,
    PRIMARY KEY (event_id, tag),
    FOREIGN KEY (event_id) REFERENCES apca_sea_shells(event_id)
);
-- 每个 event 至多一个主标签：部分唯一索引（只约束 role='primary' 的行）。
CREATE UNIQUE INDEX IF NOT EXISTS uq_sea_event_tags_one_primary
    ON apca_sea_event_tags(event_id) WHERE role = 'primary';
CREATE INDEX IF NOT EXISTS idx_sea_event_tags_tag_event
    ON apca_sea_event_tags(tag, event_id);

CREATE TABLE IF NOT EXISTS apca_sea_event_participants (
    event_id   TEXT NOT NULL,
    entity_id  TEXT NOT NULL,
    role       TEXT NOT NULL DEFAULT 'participant',
    modality   TEXT,
    confidence REAL NOT NULL DEFAULT 1.0,
    source_ref TEXT,
    PRIMARY KEY (event_id, entity_id, role),
    FOREIGN KEY (event_id) REFERENCES apca_sea_shells(event_id),
    FOREIGN KEY (entity_id) REFERENCES apca_sea_entities(entity_id)
);
CREATE INDEX IF NOT EXISTS idx_sea_participants_entity_event
    ON apca_sea_event_participants(entity_id, event_id);
CREATE INDEX IF NOT EXISTS idx_sea_event_participants_event
    ON apca_sea_event_participants(event_id);
"""


def ensure(db: sqlite3.Connection) -> None:
    """幂等建表；重复调用不改结构。"""
    db.executescript(DDL)
    db.execute(
        "INSERT OR IGNORE INTO apca_sea_meta(key, value) VALUES('schema_version', ?)",
        (SCHEMA_VERSION,),
    )
    db.commit()


def connect(path: str | Path = ":memory:") -> sqlite3.Connection:
    """只读/写通用连接：外键开、WAL（内存库自动忽略）。"""
    db = sqlite3.connect(str(path))
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    if str(path) != ":memory:":
        db.execute("PRAGMA journal_mode=WAL")
    ensure(db)
    return db


def schema_version(db: sqlite3.Connection) -> str | None:
    row = db.execute(
        "SELECT value FROM apca_sea_meta WHERE key='schema_version'").fetchone()
    return row[0] if row else None
