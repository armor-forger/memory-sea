# -*- coding: utf-8 -*-
"""L2 投影：回合 → 切片。

规则：
- 只取 user_talk 的全部 text 块 + agent_talk 中**最终**一条的 text 块；
- reasoning / tool_call / tool_result / system 一律不进入文本与成员；
- 按 (sid, scope_id, level, group_id) 分区，连续回合每 4 段封窗；
- 长块按 Unicode 码点切成 ≤2000 字，成员记 char_from/char_to（左闭右开），
  同一块的多片拼回原文，不丢字；
- slice_id 由版本+分区+有序成员确定性哈希，重放得到同一 ID。
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

MAX_CHARS = 2000
WINDOW = 4


def _canonical(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _fetch_dicts(db: sqlite3.Connection, sql: str, args: tuple = ()) -> list[dict]:
    """兼容 Row / tuple 两种 row_factory：连接来自 HTTP 壳时是 tuple。"""
    cur = db.execute(sql, args)
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def _l2_rows(db: sqlite3.Connection, sid: str) -> list[dict]:
    return _fetch_dicts(
        db,
        "SELECT e.seq, e.ts_ms, e.kind, e.scope_id, e.level, e.group_id,"
        " b.block_no, b.text"
        " FROM apca_sea_raw_events e"
        " JOIN apca_sea_raw_blocks b ON b.sid=e.sid AND b.seq=e.seq"
        " WHERE e.sid=? AND b.kind='text' AND b.text IS NOT NULL AND TRIM(b.text)<>''"
        "   AND (e.kind='user_talk' OR (e.kind='agent_talk' AND e.final=1))"
        " ORDER BY e.seq, b.block_no", (sid,))


def _closed_turns(db, sid: str, version: str) -> list[dict]:
    return _fetch_dicts(
        db,
        "SELECT turn_id, start_seq, end_seq FROM apca_sea_turns"
        " WHERE sid=? AND completeness='closed'"
        "   AND (projected_version IS NULL OR projected_version<>?)"
        " ORDER BY start_seq", (sid, version))


def _segments(turns: list[dict], rows: list[dict]) -> list[dict]:
    """每回合按权限分区切成若干段；段内保持 seq/block 顺序。"""
    by_turn: dict[str, list[dict]] = defaultdict(list)
    for t in turns:
        for r in rows:
            if t["start_seq"] < r["seq"] <= (t["end_seq"] or t["start_seq"]):
                by_turn[t["turn_id"]].append(r)
    segs: list[dict] = []
    for t in turns:
        cur: dict | None = None
        for r in by_turn.get(t["turn_id"], []):
            key = (r["scope_id"], r["level"], r["group_id"])
            if cur is None or cur["key"] != key:
                cur = {"turn_id": t["turn_id"], "key": key, "rows": []}
                segs.append(cur)
            cur["rows"].append(r)
    return segs


def _windows(segs: list[dict], flush: bool) -> tuple[list[list[dict]], int]:
    """连续、同分区、满 4 段封窗；尾窗仅在 flush 时发出。"""
    wins: list[list[dict]] = []
    acc: list[dict] = []
    dropped = 0
    for s in segs:
        if acc and acc[0]["key"] != s["key"]:
            if len(acc) == WINDOW or flush:
                wins.append(acc)
            else:
                dropped += len(acc)
            acc = []
        acc.append(s)
        if len(acc) == WINDOW:
            wins.append(acc)
            acc = []
    if acc:
        if flush:
            wins.append(acc)
        else:
            dropped += len(acc)
    return wins, dropped


def _pieces(text: str) -> list[tuple[int, int, str]]:
    out = []
    off = 0
    while off < len(text):
        piece = text[off:off + MAX_CHARS]
        out.append((off, off + len(piece), piece))
        off += len(piece)
    return out


def _build_slice(sid: str, version: str, window: list[dict]) -> dict | None:
    members: list[dict] = []
    parts: list[str] = []
    ts: list[int] = []
    for seg in window:
        for r in seg["rows"]:
            parts.append(r["text"])
            ts.append(int(r["ts_ms"]))
            for cf, ct, _ in _pieces(r["text"]):
                members.append({"sid": sid, "seq": r["seq"], "block_no": r["block_no"],
                                "char_from": cf, "char_to": ct})
    if not members:
        return None
    scope_id, level, group_id = window[0]["key"]
    body = "\n".join(parts)
    identity = {"v": version, "scope_id": scope_id, "level": level,
                "group_id": group_id, "members": members}
    slice_id = "slc_" + hashlib.sha256(_canonical(identity).encode("utf-8")).hexdigest()[:24]
    return {"slice_id": slice_id, "sid": sid,
            "window_id": f"{sid}:{version}:{window[0]['turn_id']}",
            "scope_id": scope_id, "level": level, "group_id": group_id,
            "text": body,
            "chunk_hash": hashlib.sha256(body.encode("utf-8")).hexdigest(),
            "projection_version": version, "ts_start": min(ts), "ts_end": max(ts),
            "members": members}


def _write_slice(db, sl: dict, now: float) -> None:
    db.execute(
        "INSERT OR REPLACE INTO apca_sea_slices(slice_id,sid,window_id,scope_id,level,"
        "group_id,text,chunk_hash,projection_version,status,ts_start,ts_end,created_at)"
        " VALUES(?,?,?,?,?,?,?,?,?,'active',?,?,?)",
        (sl["slice_id"], sl["sid"], sl["window_id"], sl["scope_id"], sl["level"],
         sl["group_id"], sl["text"], sl["chunk_hash"], sl["projection_version"],
         sl["ts_start"], sl["ts_end"], now))
    db.execute("DELETE FROM apca_sea_slice_members WHERE slice_id=?", (sl["slice_id"],))
    for i, m in enumerate(sl["members"]):
        db.execute(
            "INSERT INTO apca_sea_slice_members(slice_id,ordinal,sid,seq,block_no,"
            "char_from,char_to) VALUES(?,?,?,?,?,?,?)",
            (sl["slice_id"], i, m["sid"], m["seq"], m["block_no"],
             m["char_from"], m["char_to"]))


def project(db: sqlite3.Connection, sid: str | None = None, *,
            projection_version: str = "p1", flush: bool = True,
            rebuild: bool = False) -> dict:
    """把已封闭回合投影成切片；可整会话重建，结果确定。"""
    import time
    now = time.time()
    sids = [sid] if sid else [r[0] for r in db.execute(
        "SELECT DISTINCT sid FROM apca_sea_turns ORDER BY sid")]
    written: list[str] = []
    marked_turns = 0
    for s in sids:
        if rebuild and sid is not None:
            db.execute("DELETE FROM apca_sea_slice_members WHERE sid=?", (s,))
            db.execute("DELETE FROM apca_sea_slices WHERE sid=?", (s,))
            db.execute("UPDATE apca_sea_turns SET projected_version=NULL WHERE sid=?", (s,))
            db.commit()
        rows = _l2_rows(db, s)
        turns = _closed_turns(db, s, projection_version)
        if not turns:
            continue
        segs = _segments(turns, rows)
        wins, _dropped = _windows(segs, flush)
        per_turn = Counter(seg["turn_id"] for seg in segs)
        done: Counter = Counter()
        to_mark: set[str] = set()
        for win in wins:
            sl = _build_slice(s, projection_version, win)
            if sl is not None:
                _write_slice(db, sl, now)
                written.append(sl["slice_id"])
            for seg in win:
                done[seg["turn_id"]] += 1
                if done[seg["turn_id"]] == per_turn[seg["turn_id"]]:
                    to_mark.add(seg["turn_id"])
        for tid in sorted(to_mark):
            db.execute("UPDATE apca_sea_turns SET projected_version=? WHERE turn_id=?",
                       (projection_version, tid))
            marked_turns += 1
        db.commit()
    return {"slices": len(written), "slice_ids": written,
            "turns_projected": marked_turns, "sids": len(sids)}
