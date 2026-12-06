# -*- coding: utf-8 -*-
"""L1 入库 v2：连续水位、幂等、冲突宁拒。

边界：
- 一个批次必须覆盖 from_seq..through_seq 的**每个**物理 seq；缺一个就是 GAP。
- 不信任客户端哈希/水位/scope：native_hash 由服务端按固定序列化重算。
- 先归档、后提交；信封/块/回合/水位同一事务，失败零部分成功。
- 旧 apca_ingest_state.through_seq 不读、不写；v2 水位单表按 (source_id, sid)。
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sea_kinds import classify, KIND_AGENT_TALK, KIND_TOOL_CALL, TEXT_BLOCK_KINDS  # noqa: E402

SCHEMA = "apca.ingest.v2/1"


class SeaError(Exception):
    """业务错误：code 供 HTTP 映射与测试断言；detail 只放结构化事实。"""

    def __init__(self, code: str, message: str, detail: dict | None = None):
        super().__init__(message)
        self.code = code
        self.detail = detail or {}


def canonical(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def event_hash(ev: dict) -> str:
    """整事件哈希：客户端给的 content_sha256 不参与，防止自证。"""
    core = {
        "seq": ev["seq"],
        "ts_ms": ev["ts_ms"],
        "type": ev["type"],
        "blocks": _norm_blocks(ev),
        "surface_op": ev.get("surface_op"),
        "source_seqs": ev.get("source_seqs") or [],
        "scope_id": ev.get("scope_id", "private"),
        "level": ev.get("level", "fact"),
        "group_id": ev.get("group_id"),
        "source_kind": ev.get("source_kind"),
        "synthetic": bool(ev.get("synthetic", False)),
        "tool_name": ev.get("tool_name"),
    }
    return sha256_text(canonical(core))


def _norm_blocks(ev: dict) -> list[dict]:
    out: list[dict] = []
    for raw in ev.get("blocks") or []:
        if not isinstance(raw, dict):
            raise SeaError("INVALID_BATCH", "block must be object")
        kind = raw.get("kind") or "other"
        text = raw.get("text")
        if kind in TEXT_BLOCK_KINDS:
            if not isinstance(text, str):
                raise SeaError("INVALID_BATCH",
                               f"text block requires string text (seq={ev.get('seq')})")
        elif text is not None and not isinstance(text, str):
            raise SeaError("INVALID_BATCH", "block text must be string or null")
        item = {"kind": kind, "text": text}
        if raw.get("name"):
            item["name"] = raw["name"]
        out.append(item)
    return out


def _validate_shape(payload: dict) -> tuple[str, str, list[dict], int, int]:
    if payload.get("schema") != SCHEMA:
        raise SeaError("INVALID_BATCH", f"schema must be {SCHEMA}")
    src = payload.get("source") or {}
    if not src.get("source_id") or not src.get("framework"):
        raise SeaError("INVALID_BATCH", "source.source_id/framework required")
    sid = payload.get("sid")
    if not isinstance(sid, str) or not sid:
        raise SeaError("INVALID_BATCH", "sid required")
    events = payload.get("events")
    if not isinstance(events, list) or not events:
        raise SeaError("INVALID_BATCH", "events required")
    seqs = [e.get("seq") for e in events]
    if any(not isinstance(s, int) or s < 0 for s in seqs):
        raise SeaError("INVALID_BATCH", "seq must be non-negative int")
    if len(set(seqs)) != len(seqs):
        raise SeaError("INVALID_BATCH", "duplicate seq in batch")
    events = sorted(events, key=lambda e: e["seq"])
    for ev in events:
        if not isinstance(ev.get("ts_ms"), int):
            raise SeaError("INVALID_BATCH", f"ts_ms required (seq={ev['seq']})")
        if not isinstance(ev.get("type"), str) or not ev["type"]:
            raise SeaError("INVALID_BATCH", f"type required (seq={ev['seq']})")
    from_seq = payload.get("from_seq", events[0]["seq"])
    through = payload.get("through_seq", events[-1]["seq"])
    if not isinstance(from_seq, int) or not isinstance(through, int) or through < from_seq:
        raise SeaError("INVALID_BATCH", "invalid from_seq/through_seq")
    expected = list(range(from_seq, through + 1))
    got = [e["seq"] for e in events]
    if got != expected:
        missing = sorted(set(expected) - set(got))
        if missing and set(got).issubset(set(expected)):
            raise SeaError("GAP", "batch has seq gap",
                           {"missing": missing, "expected_from": missing[0],
                            "expected_through": through})
        raise SeaError("INVALID_BATCH", "events must exactly cover from_seq..through_seq")
    return src["source_id"], sid, events, from_seq, through


def current_through(db: sqlite3.Connection, source_id: str, sid: str) -> int:
    row = db.execute(
        "SELECT through_seq FROM apca_sea_state_v2 WHERE source_id=? AND sid=?",
        (source_id, sid)).fetchone()
    return int(row[0]) if row else -1


def get_state(db: sqlite3.Connection, source_id: str, sid: str) -> dict:
    return {"source_id": source_id, "sid": sid,
            "through_seq": current_through(db, source_id, sid)}


def _upsert_source(db, src: dict, now: float) -> None:
    db.execute(
        "INSERT INTO apca_sea_sources(source_id,framework,fw_version,format_version,"
        "adapter_version,created_at) VALUES(?,?,?,?,?,?)"
        " ON CONFLICT(source_id) DO UPDATE SET framework=excluded.framework,"
        " fw_version=excluded.fw_version, format_version=excluded.format_version,"
        " adapter_version=excluded.adapter_version",
        (src["source_id"], src["framework"], src.get("version"),
         src.get("format_version"), src.get("adapter"), now))


def _insert_event(db, sid: str, source_id: str, ev: dict, now: float) -> None:
    blocks = _norm_blocks(ev)
    kind = classify(ev["type"], ev)
    pointer = canonical({"sid": sid, "seq": ev["seq"]})
    db.execute(
        "INSERT INTO apca_sea_raw_events(sid,seq,source_id,ts_ms,type,kind,final,"
        "native_hash,raw_pointer,surface_op,source_seqs,scope_id,level,group_id,archived_at)"
        " VALUES(?,?,?,?,?,?,0,?,?,?,?,?,?,?,?)",
        (sid, ev["seq"], source_id, ev["ts_ms"], ev["type"], kind,
         event_hash(ev), pointer,
         canonical(ev["surface_op"]) if ev.get("surface_op") else None,
         canonical(ev.get("source_seqs") or []),
         ev.get("scope_id", "private"), ev.get("level", "fact"),
         ev.get("group_id"), now))
    for i, b in enumerate(blocks):
        db.execute(
            "INSERT INTO apca_sea_raw_blocks(sid,seq,block_no,kind,text,sha256)"
            " VALUES(?,?,?,?,?,?)",
            (sid, ev["seq"], i, b["kind"], b["text"], sha256_text(canonical(b))))


def derive_turns(events: list[dict]) -> list[dict]:
    """机械推导回合：turn/start..turn/end；缺 end 记 open，孤儿 end 记 partial。"""
    turns: list[dict] = []
    cur: dict | None = None
    for ev in events:
        t = ev["type"]
        if t == "turn/start":
            if cur is not None:
                turns.append({**cur, "end_seq": None, "end_kind": None,
                              "completeness": "open"})
            cur = {"start_seq": ev["seq"], "events": []}
        elif t == "turn/end":
            if cur is None:
                turns.append({"start_seq": ev["seq"], "end_seq": ev["seq"],
                              "end_kind": ev.get("reason_kind") or "completed",
                              "completeness": "partial", "events": []})
            else:
                cur["end_seq"] = ev["seq"]
                cur["end_kind"] = ev.get("reason_kind") or "completed"
                cur["completeness"] = "closed"
                turns.append(cur)
                cur = None
        elif cur is not None:
            cur["events"].append(ev)
    if cur is not None:
        turns.append({**cur, "end_seq": None, "end_kind": None, "completeness": "open"})
    return turns


def _turn_counts(events: list[dict]) -> tuple[dict, dict]:
    counts: dict[str, int] = {}
    rollup: dict[str, int] = {}
    for ev in events:
        kind = classify(ev["type"], ev)
        counts[kind] = counts.get(kind, 0) + 1
        for b in ev.get("blocks") or []:
            bk = b.get("kind") or "other"
            if bk not in TEXT_BLOCK_KINDS:
                key = f"block:{bk}"
                counts[key] = counts.get(key, 0) + 1
        if kind == KIND_TOOL_CALL:
            name = ev.get("tool_name") or "unknown"
            rollup[name] = rollup.get(name, 0) + 1
    return counts, rollup


def _upsert_turns(db, sid: str, events: list[dict], now: float) -> list[dict]:
    turns = derive_turns(events)
    for t in turns:
        counts, rollup = _turn_counts(t["events"])
        turn_id = f"{sid}:{t['start_seq']}"
        db.execute(
            "INSERT INTO apca_sea_turns(turn_id,sid,start_seq,end_seq,end_kind,"
            "completeness,counts,tool_rollup,projected_version,created_at)"
            " VALUES(?,?,?,?,?,?,?,?,NULL,?)"
            " ON CONFLICT(turn_id) DO UPDATE SET end_seq=excluded.end_seq,"
            " end_kind=excluded.end_kind, completeness=excluded.completeness,"
            " counts=excluded.counts, tool_rollup=excluded.tool_rollup",
            (turn_id, sid, t["start_seq"], t["end_seq"], t["end_kind"],
             t["completeness"], canonical(counts), canonical(rollup), now))
    return turns


def _mark_final(db, sid: str, turns: list[dict]) -> None:
    """正常完成回合的**最后一条** assistant 文本才升格为最终答复。

    中间说明、被中断的半句、无 text 的 assistant 事件都不标。
    """
    for t in turns:
        if t["completeness"] != "closed" or t["end_kind"] != "completed":
            continue
        candidates = [e["seq"] for e in t["events"]
                      if classify(e["type"], e) == KIND_AGENT_TALK
                      and any(b.get("kind") in TEXT_BLOCK_KINDS
                              and (b.get("text") or "").strip()
                              for b in e.get("blocks") or [])]
        if candidates:
            db.execute("UPDATE apca_sea_raw_events SET final=1 WHERE sid=? AND seq=?",
                       (sid, max(candidates)))


def archive(db: sqlite3.Connection, payload: dict, now: float | None = None) -> dict:
    """POST /ingest/v2/batch 的落库实现。成功返回 ack，失败抛 SeaError。"""
    now = time.time() if now is None else now
    source_id, sid, events, from_seq, through = _validate_shape(payload)
    current = current_through(db, source_id, sid)

    hashed = [(ev, event_hash(ev)) for ev in events]
    # 1) 同键异内容：宁拒不猜，且先于任何写入。
    for ev, h in hashed:
        row = db.execute(
            "SELECT native_hash FROM apca_sea_raw_events WHERE sid=? AND seq=?",
            (sid, ev["seq"])).fetchone()
        if row is not None and row[0] != h:
            raise SeaError("CONTENT_CONFLICT",
                           f"seq {ev['seq']} already archived with different content",
                           {"seq": ev["seq"], "through_seq": current})
    # 2) 整批已归档 = 无副作用成功（重发/重放）。
    if current >= through:
        rows = {int(r[0]): r[1] for r in db.execute(
            "SELECT seq, native_hash FROM apca_sea_raw_events"
            " WHERE sid=? AND seq BETWEEN ? AND ?", (sid, from_seq, through))}
        if len(rows) == len(events) and all(rows.get(ev["seq"]) == h for ev, h in hashed):
            return {"ok": True, "accepted": 0, "duplicates": len(events),
                    "through_seq": current, "replay": True}
    # 3) 乐观并发：客户端基于的水位必须等于现值。
    expected_through = payload.get("expected_through")
    if expected_through is not None and expected_through != current:
        raise SeaError("STALE_WATERMARK", "expected_through does not match",
                       {"current": current, "expected_through": expected_through})
    # 4) 只接受紧接水位的下一段。
    if from_seq != current + 1:
        raise SeaError("GAP", "batch does not continue watermark",
                       {"expected_from": current + 1, "got_from": from_seq})

    turns = derive_turns(events)
    try:
        _upsert_source(db, payload["source"], now)
        for ev in events:
            _insert_event(db, sid, source_id, ev, now)
        _upsert_turns(db, sid, events, now)
        _mark_final(db, sid, turns)
        db.execute(
            "INSERT INTO apca_sea_state_v2(source_id,sid,through_seq,updated_at)"
            " VALUES(?,?,?,?) ON CONFLICT(source_id,sid) DO UPDATE SET"
            " through_seq=excluded.through_seq, updated_at=excluded.updated_at",
            (source_id, sid, through, now))
        db.commit()
    except Exception:
        db.rollback()
        raise
    return {"ok": True, "accepted": len(events), "duplicates": 0,
            "through_seq": through, "turns": len(turns)}
