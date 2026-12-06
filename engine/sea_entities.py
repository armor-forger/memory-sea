# -*- coding: utf-8 -*-
"""E 层：实体 / 别名 / 属性 / 标签 / 参与 的写入与只读查询（最小集）。

边界：
- 只读写 `apca_sea_entities` / `apca_sea_entity_aliases` / `apca_sea_entity_attrs`
  / `apca_sea_event_tags` / `apca_sea_event_participants` 五张新表；
  **不建边表**（关系即关联表本身，靠 SQL 过滤/自连接），不改旧表。
- 全部 SQL 参数化：SQL 文本是常量，取值一律走 `?` 占位符，不拼字符串。
- 所有查询都带 `scope_id` 过滤：跨 scope 读返回空集，跨 scope 写抛错。
- 只读函数（`resolve_entity` / `get_entity` / `candidates_by_attr` /
  `entity_timeline` / `cooccur`）不写库、不 commit、不 DDL。
- 异常沿用既有模块的“稳定码”风格（同 `sea_ingest.SeaError` /
  `sea_query.QueryError`）：`EntityError.code` 取
  `INVALID_ARGUMENT` / `ENTITY_NOT_FOUND` / `EVENT_NOT_FOUND` / `ENTITY_CONFLICT`。

语义要点：
- 实体身份在 `(scope_id, canonical)` 上唯一；`entity_id` 由二者派生
  （稳定、可重算，重复 upsert 幂等）。
- 单值属性：同 `(entity_id, key)` 写入新值自动结束旧记录（`valid_to` +
  `status='superseded'`），历史保留；值未变则幂等，不产生新版本。
- 标签：PK `(event_id, tag)`；每个 event 至多一个 `role='primary'`
  （DB 部分唯一索引兜底，本模块先给出 `ENTITY_CONFLICT`）。
- 事件以 L3 `apca_sea_shells(event_id)` 为准；标签/参与必须挂在存在的贝上。
"""
from __future__ import annotations

import hashlib
import re
import sqlite3
import time
import unicodedata

# 稳定错误码（与 sea_ingest / sea_query 同形，供上层映射）。
INVALID_ARGUMENT = "INVALID_ARGUMENT"
ENTITY_NOT_FOUND = "ENTITY_NOT_FOUND"
EVENT_NOT_FOUND = "EVENT_NOT_FOUND"
ENTITY_CONFLICT = "ENTITY_CONFLICT"

MAX_TEXT_CP = 256
MAX_KEY_CP = 128
MAX_LIMIT = 50
DEFAULT_LIMIT = 8
DEFAULT_CANDIDATE_LIMIT = 20

ENTITY_STATUSES = frozenset({"active", "merged", "archived"})
ALIAS_STATUSES = frozenset({"active", "rejected"})
TAG_ROLES = frozenset({"primary", "secondary"})


class EntityError(Exception):
    """业务错误：`code` 供上层与测试断言；`detail` 只放结构化事实。"""

    def __init__(self, code: str, message: str = "", detail: dict | None = None):
        super().__init__(message or code)
        self.code = code
        self.message = message or code
        self.detail = detail or {}


# ---------------------------------------------------------------- 规范化工具

def _norm_text(text: str) -> str:
    """NFKC + 折叠空白：规范名/别名/标签/文本属性共用的展示层规范化。"""
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", text)).strip()


def normalize_value(value_type: str, raw: str) -> str:
    """按类型归一化属性值（匹配用）。

    - phone：NFKC 后只留数字（`138-0013-8000` / 全角数字 → `13800138000`）
    - address：NFKC + casefold + 去掉所有空白（`江城 厂` → `江城厂`）
    - 其他：NFKC + casefold + 折叠空白
    """
    if not isinstance(value_type, str) or not value_type.strip():
        raise EntityError(INVALID_ARGUMENT, "value_type must be non-empty string")
    text = _require_text(raw, "value")
    kind = value_type.strip().lower()
    if kind == "phone":
        digits = re.sub(r"\D", "", unicodedata.normalize("NFKC", text))
        if not digits:
            raise EntityError(INVALID_ARGUMENT, "phone value has no digit")
        return digits
    if kind == "address":
        return re.sub(r"\s+", "", unicodedata.normalize("NFKC", text).casefold())
    return _norm_text(text).casefold()


def _candidate_norms(raw: str) -> tuple[str, str, str]:
    """`candidates_by_attr` 不知道 value_type，同时试文本/地址/电话三种归一化。"""
    text = _norm_text(raw).casefold()
    if not text:
        raise EntityError(INVALID_ARGUMENT, "value must be non-empty")
    addr = re.sub(r"\s+", "", unicodedata.normalize("NFKC", raw).casefold())
    digits = re.sub(r"\D", "", unicodedata.normalize("NFKC", raw))
    return text, addr, digits or text


# ---------------------------------------------------------------- 入参校验

def _require_text(value, name: str, max_cp: int = MAX_TEXT_CP) -> str:
    if not isinstance(value, str):
        raise EntityError(INVALID_ARGUMENT, f"{name} must be string")
    text = value.strip()
    if not text:
        raise EntityError(INVALID_ARGUMENT, f"{name} must be non-empty")
    if len(text) > max_cp:
        raise EntityError(INVALID_ARGUMENT, f"{name} exceeds {max_cp} code points")
    return text


def _optional_text(value, name: str, max_cp: int = MAX_TEXT_CP) -> str | None:
    if value is None:
        return None
    return _require_text(value, name, max_cp)


def _limit(value, default: int) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise EntityError(INVALID_ARGUMENT, "limit must be int")
    if not 1 <= value <= MAX_LIMIT:
        raise EntityError(INVALID_ARGUMENT, f"limit must be in 1..{MAX_LIMIT}")
    return value


def _confidence(value, default: float = 1.0) -> float:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise EntityError(INVALID_ARGUMENT, "confidence must be number in 0..1")
    v = float(value)
    if not 0.0 <= v <= 1.0:
        raise EntityError(INVALID_ARGUMENT, "confidence must be in 0..1")
    return v


def _now(now: float | None) -> float:
    return time.time() if now is None else float(now)


def _entity_id(scope_id: str, canonical: str) -> str:
    """由 (scope_id, canonical) 派生稳定 ID，重复 upsert/多进程可复算。"""
    digest = hashlib.sha256(f"{scope_id}\x1f{canonical}".encode("utf-8")).hexdigest()
    return "ent_" + digest[:24]


# ---------------------------------------------------------------- 行读取

_ENTITY_SQL = (
    "SELECT entity_id, canonical, type, scope_id, status"
    " FROM apca_sea_entities WHERE entity_id=?")
_ENTITY_SCOPE_SQL = _ENTITY_SQL + " AND scope_id=?"


def get_entity(db: sqlite3.Connection, entity_id, scope_id=None) -> dict | None:
    """按 ID 取实体；给 scope 时只在该分区内可见（跨 scope 返回 None）。"""
    eid = _require_text(entity_id, "entity_id")
    if scope_id is None:
        row = db.execute(_ENTITY_SQL, (eid,)).fetchone()
    else:
        row = db.execute(_ENTITY_SCOPE_SQL,
                         (eid, _require_text(scope_id, "scope_id"))).fetchone()
    return dict(row) if row is not None else None


def resolve_entity(db: sqlite3.Connection, entity, scope_id) -> str | None:
    """按 ID → 规范名 → 活跃别名解析实体；scope 外一律 None（只读）。"""
    ref = _require_text(entity, "entity")
    scope = _require_text(scope_id, "scope_id")
    row = db.execute(_ENTITY_SCOPE_SQL, (ref, scope)).fetchone()
    if row is not None:
        return row["entity_id"]
    row = db.execute(
        "SELECT entity_id FROM apca_sea_entities"
        " WHERE scope_id=? AND canonical=? AND status='active'", (scope, ref)).fetchone()
    if row is not None:
        return row["entity_id"]
    row = db.execute(
        "SELECT entity_id FROM apca_sea_entity_aliases"
        " WHERE scope_id=? AND alias=? AND status='active'", (scope, ref)).fetchone()
    return row["entity_id"] if row is not None else None


def _active_entity(db: sqlite3.Connection, entity_id: str,
                   scope_id: str | None) -> dict | None:
    """写操作用：实体必须存在且为 active；给 scope 时必须同分区。"""
    row = get_entity(db, entity_id, scope_id)
    if row is None or row["status"] != "active":
        return None
    return row


# ---------------------------------------------------------------- 写入

def upsert_entity(db: sqlite3.Connection, canonical, type, scope_id, *,
                  status: str = "active", now: float | None = None) -> str:
    """按 (scope_id, canonical) 幂等建实体，返回 entity_id。"""
    canon = _norm_text(_require_text(canonical, "canonical"))
    if not canon:
        raise EntityError(INVALID_ARGUMENT, "canonical must be non-empty")
    etype = _require_text(type, "type", MAX_KEY_CP)
    scope = _require_text(scope_id, "scope_id", MAX_KEY_CP)
    if not isinstance(status, str) or status not in ENTITY_STATUSES:
        raise EntityError(INVALID_ARGUMENT,
                          f"status must be one of {sorted(ENTITY_STATUSES)}")
    ts = _now(now)
    derived = _entity_id(scope, canon)
    try:
        db.execute(
            "INSERT OR IGNORE INTO apca_sea_entities"
            "(entity_id,canonical,type,scope_id,status,created_at,updated_at)"
            " VALUES(?,?,?,?,?,?,?)",
            (derived, canon, etype, scope, status, ts, ts))
        row = db.execute(
            "SELECT entity_id FROM apca_sea_entities"
            " WHERE scope_id=? AND canonical=?", (scope, canon)).fetchone()
        if row is None:  # 理论上不可达：INSERT 被忽略又查不到行
            raise EntityError(ENTITY_CONFLICT, "entity insert was ignored")
        eid = row["entity_id"]
        db.execute(
            "UPDATE apca_sea_entities SET type=?, status=?, updated_at=?"
            " WHERE entity_id=?", (etype, status, ts, eid))
        db.commit()
    except EntityError:
        db.rollback()
        raise
    except Exception:
        db.rollback()
        raise
    return eid


def add_alias(db: sqlite3.Connection, entity_id, alias, scope_id=None, *,
              status: str = "active", confidence=1.0) -> str:
    """给实体加别名；同 scope 一个别名只能指向一个实体，冲突抛 ENTITY_CONFLICT。"""
    eid = _require_text(entity_id, "entity_id")
    alias_norm = _norm_text(_require_text(alias, "alias"))
    if not alias_norm:
        raise EntityError(INVALID_ARGUMENT, "alias must be non-empty")
    if not isinstance(status, str) or status not in ALIAS_STATUSES:
        raise EntityError(INVALID_ARGUMENT,
                          f"status must be one of {sorted(ALIAS_STATUSES)}")
    conf = _confidence(confidence)
    target = _active_entity(db, eid, scope_id)
    if target is None:
        raise EntityError(ENTITY_NOT_FOUND, "entity not found in scope")
    scope = target["scope_id"]
    try:
        existing = db.execute(
            "SELECT entity_id FROM apca_sea_entity_aliases"
            " WHERE alias=? AND scope_id=?", (alias_norm, scope)).fetchone()
        if existing is not None and existing["entity_id"] != eid:
            raise EntityError(
                ENTITY_CONFLICT, "alias already bound to another entity in this scope",
                {"alias": alias_norm, "scope_id": scope})
        db.execute(
            "INSERT INTO apca_sea_entity_aliases"
            "(alias,entity_id,scope_id,status,confidence) VALUES(?,?,?,?,?)"
            " ON CONFLICT(alias,scope_id) DO UPDATE SET"
            " entity_id=excluded.entity_id, status=excluded.status,"
            " confidence=excluded.confidence",
            (alias_norm, eid, scope, status, conf))
        db.commit()
    except EntityError:
        db.rollback()
        raise
    except sqlite3.IntegrityError as exc:
        db.rollback()
        raise EntityError(ENTITY_CONFLICT, "alias conflict", {"alias": alias_norm}) from exc
    except Exception:
        db.rollback()
        raise
    return eid


def set_attr(db: sqlite3.Connection, entity_id, key, value_raw, *,
             value_type: str = "text", scope_id=None, evidence_ref=None,
             now: float | None = None) -> dict:
    """写单值属性：新值结束旧记录（valid_to + superseded），历史保留。

    返回写入/命中的属性快照（含 created 标记）。值未变时幂等。
    """
    eid = _require_text(entity_id, "entity_id")
    attr_key = _require_text(key, "key", MAX_KEY_CP)
    raw = _require_text(value_raw, "value_raw")
    value_type = _require_text(value_type, "value_type", MAX_KEY_CP).lower()
    ev_ref = _optional_text(evidence_ref, "evidence_ref")
    target = _active_entity(db, eid, scope_id)
    if target is None:
        raise EntityError(ENTITY_NOT_FOUND, "entity not found in scope")
    scope = target["scope_id"]
    value_norm = normalize_value(value_type, raw)
    ts = _now(now)
    try:
        latest = db.execute(
            "SELECT COALESCE(MAX(valid_from), 0) FROM apca_sea_entity_attrs"
            " WHERE entity_id=? AND key=?", (eid, attr_key)).fetchone()
        if latest is not None and latest[0] and ts <= latest[0]:
            ts = float(latest[0]) + 1e-6  # PK 含 valid_from：同毫秒写入也保持单调
        opened = db.execute(
            "SELECT valid_from, value_norm, value_raw, value_type, evidence_ref"
            " FROM apca_sea_entity_attrs"
            " WHERE entity_id=? AND key=? AND valid_to IS NULL"
            " ORDER BY valid_from DESC LIMIT 1", (eid, attr_key)).fetchone()
        if opened is not None and opened["value_norm"] == value_norm:
            if ev_ref is not None and ev_ref != opened["evidence_ref"]:
                db.execute(
                    "UPDATE apca_sea_entity_attrs SET evidence_ref=?"
                    " WHERE entity_id=? AND key=? AND valid_from=?",
                    (ev_ref, eid, attr_key, opened["valid_from"]))
            db.commit()
            return {
                "entity_id": eid, "key": attr_key, "value_norm": value_norm,
                "value_raw": opened["value_raw"], "value_type": opened["value_type"],
                "valid_from": opened["valid_from"], "valid_to": None,
                "evidence_ref": ev_ref if ev_ref is not None else opened["evidence_ref"],
                "scope_id": scope, "status": "current", "created": False,
            }
        if opened is not None:
            db.execute(
                "UPDATE apca_sea_entity_attrs SET valid_to=?, status='superseded'"
                " WHERE entity_id=? AND key=? AND valid_to IS NULL",
                (ts, eid, attr_key))
        db.execute(
            "INSERT INTO apca_sea_entity_attrs"
            "(entity_id,key,value_norm,value_raw,value_type,valid_from,valid_to,"
            " evidence_ref,scope_id,status) VALUES(?,?,?,?,?,?,NULL,?,?,'current')",
            (eid, attr_key, value_norm, raw, value_type, ts, ev_ref, scope))
        db.commit()
    except EntityError:
        db.rollback()
        raise
    except Exception:
        db.rollback()
        raise
    return {
        "entity_id": eid, "key": attr_key, "value_norm": value_norm,
        "value_raw": raw, "value_type": value_type, "valid_from": ts,
        "valid_to": None, "evidence_ref": ev_ref, "scope_id": scope,
        "status": "current", "created": True,
    }


def link_event(db: sqlite3.Connection, event_id, entity_id, *,
               role: str = "participant", modality=None, confidence=None,
               source_ref=None, scope_id=None) -> dict:
    """把实体挂到事件上（participant）；事件必须有 L3 贝，跨 scope 拒绝。"""
    ev = _require_text(event_id, "event_id", MAX_KEY_CP)
    eid = _require_text(entity_id, "entity_id")
    role_norm = _require_text(role, "role", MAX_KEY_CP)
    mod = _optional_text(modality, "modality", MAX_KEY_CP)
    src = _optional_text(source_ref, "source_ref")
    conf = _confidence(confidence)
    scope_arg = None if scope_id is None else _require_text(scope_id, "scope_id", MAX_KEY_CP)
    if scope_arg is None:
        shell = db.execute(
            "SELECT event_id, scope_id FROM apca_sea_shells WHERE event_id=?",
            (ev,)).fetchone()
    else:
        shell = db.execute(
            "SELECT event_id, scope_id FROM apca_sea_shells"
            " WHERE event_id=? AND scope_id=?", (ev, scope_arg)).fetchone()
    if shell is None:
        raise EntityError(EVENT_NOT_FOUND, "event not found in scope")
    target = _active_entity(db, eid, scope_arg)
    if target is None:
        raise EntityError(ENTITY_NOT_FOUND, "entity not found in scope")
    if target["scope_id"] != shell["scope_id"]:
        raise EntityError(
            ENTITY_CONFLICT, "cross-scope participant link rejected",
            {"event_scope": shell["scope_id"], "entity_scope": target["scope_id"]})
    try:
        db.execute(
            "INSERT INTO apca_sea_event_participants"
            "(event_id,entity_id,role,modality,confidence,source_ref)"
            " VALUES(?,?,?,?,?,?)"
            " ON CONFLICT(event_id,entity_id,role) DO UPDATE SET"
            " modality=excluded.modality, confidence=excluded.confidence,"
            " source_ref=excluded.source_ref",
            (ev, eid, role_norm, mod, conf, src))
        db.commit()
    except sqlite3.IntegrityError as exc:
        db.rollback()
        raise EntityError(ENTITY_CONFLICT, "participant conflict",
                          {"event_id": ev, "entity_id": eid}) from exc
    except Exception:
        db.rollback()
        raise
    return {"event_id": ev, "entity_id": eid, "role": role_norm,
            "modality": mod, "confidence": conf, "source_ref": src,
            "scope_id": shell["scope_id"]}


def add_tag(db: sqlite3.Connection, event_id, tag, *, role: str = "secondary",
            source=None, confidence=1.0, scope_id=None) -> dict:
    """给事件加标签；每个 event 只允许一个 primary，冲突抛 ENTITY_CONFLICT。"""
    ev = _require_text(event_id, "event_id", MAX_KEY_CP)
    tag_norm = _norm_text(_require_text(tag, "tag", MAX_KEY_CP))
    if not tag_norm:
        raise EntityError(INVALID_ARGUMENT, "tag must be non-empty")
    if not isinstance(role, str) or role not in TAG_ROLES:
        raise EntityError(INVALID_ARGUMENT, f"role must be one of {sorted(TAG_ROLES)}")
    src = _optional_text(source, "source", MAX_KEY_CP)
    conf = _confidence(confidence)
    scope_arg = None if scope_id is None else _require_text(scope_id, "scope_id", MAX_KEY_CP)
    if scope_arg is None:
        shell = db.execute(
            "SELECT event_id, scope_id FROM apca_sea_shells WHERE event_id=?",
            (ev,)).fetchone()
    else:
        shell = db.execute(
            "SELECT event_id, scope_id FROM apca_sea_shells"
            " WHERE event_id=? AND scope_id=?", (ev, scope_arg)).fetchone()
    if shell is None:
        raise EntityError(EVENT_NOT_FOUND, "event not found in scope")
    try:
        if role == "primary":
            taken = db.execute(
                "SELECT tag FROM apca_sea_event_tags"
                " WHERE event_id=? AND role='primary'", (ev,)).fetchone()
            if taken is not None and taken["tag"] != tag_norm:
                raise EntityError(
                    ENTITY_CONFLICT, "event already has a primary tag",
                    {"event_id": ev, "existing": taken["tag"], "incoming": tag_norm})
        db.execute(
            "INSERT INTO apca_sea_event_tags(event_id,tag,role,source,confidence)"
            " VALUES(?,?,?,?,?)"
            " ON CONFLICT(event_id,tag) DO UPDATE SET"
            " role=excluded.role, source=excluded.source,"
            " confidence=excluded.confidence",
            (ev, tag_norm, role, src, conf))
        db.commit()
    except EntityError:
        db.rollback()
        raise
    except sqlite3.IntegrityError as exc:
        db.rollback()
        raise EntityError(ENTITY_CONFLICT, "tag conflict",
                          {"event_id": ev, "tag": tag_norm}) from exc
    except Exception:
        db.rollback()
        raise
    return {"event_id": ev, "tag": tag_norm, "role": role, "source": src,
            "confidence": conf, "scope_id": shell["scope_id"]}


# ---------------------------------------------------------------- 只读查询

_CANDIDATES_SQL = (
    "SELECT a.entity_id, e.canonical, e.type AS entity_type, a.scope_id,"
    " a.key, a.value_norm, a.value_raw, a.value_type, a.valid_from, a.evidence_ref"
    " FROM apca_sea_entity_attrs a"
    " JOIN apca_sea_entities e ON e.entity_id = a.entity_id"
    " WHERE a.key = ? AND a.scope_id = ? AND e.scope_id = ?"
    " AND a.status = 'current' AND a.valid_to IS NULL AND e.status = 'active'"
    " AND a.value_norm IN (?, ?, ?)"
    " ORDER BY a.valid_from ASC, a.entity_id ASC LIMIT ?")


def candidates_by_attr(db: sqlite3.Connection, key, value, scope_id, *,
                       limit=None) -> list[dict]:
    """同属性值候选（同电话/同地址等）：只读、带 scope 过滤。

    同时按文本/地址/电话三种归一化匹配，调用方不必知道写入时的 value_type。
    """
    attr_key = _require_text(key, "key", MAX_KEY_CP)
    raw = _require_text(value, "value")
    scope = _require_text(scope_id, "scope_id", MAX_KEY_CP)
    lim = _limit(limit, DEFAULT_CANDIDATE_LIMIT)
    text_norm, addr_norm, digit_norm = _candidate_norms(raw)
    rows = db.execute(_CANDIDATES_SQL,
                      (attr_key, scope, scope, text_norm, addr_norm, digit_norm, lim))
    return [dict(r) for r in rows]


_TIMELINE_SQL = (
    "SELECT s.event_id, s.start_ts, s.end_ts, s.domain_id, s.thread,"
    " s.business_status, s.record_state, s.start_ref, s.end_ref,"
    " p.role, p.modality, p.source_ref"
    " FROM apca_sea_event_participants p"
    " JOIN apca_sea_shells s ON s.event_id = p.event_id"
    " JOIN apca_sea_entities e ON e.entity_id = p.entity_id"
    " WHERE p.entity_id = ? AND s.scope_id = ? AND e.scope_id = ?"
    " ORDER BY COALESCE(s.start_ts, s.end_ts, 0) ASC, s.event_id ASC LIMIT ?")


def entity_timeline(db: sqlite3.Connection, entity, scope_id, limit=None) -> list[dict]:
    """实体时间线：participants ⋈ shells；贝为空时返回 []（不报错）。只读。"""
    _require_text(entity, "entity")
    scope = _require_text(scope_id, "scope_id", MAX_KEY_CP)
    lim = _limit(limit, DEFAULT_LIMIT)
    eid = resolve_entity(db, entity, scope)
    if eid is None:
        return []
    rows = db.execute(_TIMELINE_SQL, (eid, scope, scope, lim))
    out: list[dict] = []
    for r in rows:
        ts = r["start_ts"] if r["start_ts"] is not None else r["end_ts"]
        out.append({
            "event_id": r["event_id"],
            "ts": ts,
            "domain_id": r["domain_id"],
            "thread": r["thread"],
            "business_status": r["business_status"],
            "record_state": r["record_state"],
            "role": r["role"],
            "modality": r["modality"],
            "ref": r["start_ref"] if r["start_ref"] is not None else r["end_ref"],
            "entity_id": eid,
        })
    return out


_COOCCUR_SQL = (
    "SELECT e2.entity_id AS entity_id, e2.canonical AS canonical,"
    " COUNT(DISTINCT p1.event_id) AS cooccur_count,"
    " GROUP_CONCAT(DISTINCT p1.event_id) AS event_ids"
    " FROM apca_sea_event_participants p1"
    " JOIN apca_sea_event_participants p2"
    " ON p2.event_id = p1.event_id AND p2.entity_id <> p1.entity_id"
    " JOIN apca_sea_shells s ON s.event_id = p1.event_id"
    " JOIN apca_sea_entities e2 ON e2.entity_id = p2.entity_id"
    " WHERE p1.entity_id = ? AND s.scope_id = ? AND e2.scope_id = ?"
    " GROUP BY e2.entity_id, e2.canonical"
    " ORDER BY cooccur_count DESC, e2.canonical ASC, e2.entity_id ASC LIMIT ?")


def cooccur(db: sqlite3.Connection, entity, scope_id, limit=None) -> list[dict]:
    """同事件共现计数（participants 自连接），带 scope 过滤。只读。"""
    _require_text(entity, "entity")
    scope = _require_text(scope_id, "scope_id", MAX_KEY_CP)
    lim = _limit(limit, DEFAULT_LIMIT)
    eid = resolve_entity(db, entity, scope)
    if eid is None:
        return []
    rows = db.execute(_COOCCUR_SQL, (eid, scope, scope, lim))
    out: list[dict] = []
    for r in rows:
        ids = [x for x in (r["event_ids"] or "").split(",") if x]
        out.append({
            "entity_id": r["entity_id"],
            "canonical": r["canonical"],
            "count": int(r["cooccur_count"]),
            "event_ids": ids,
        })
    return out
