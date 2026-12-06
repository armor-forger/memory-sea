# -*- coding: utf-8 -*-
"""APCA 信封落库—— DSH 等框架上传的规范信封 → L1/L2 索引层。

设计依据：APCA/docs/APCA_总体设计_v1.0.md §2/§3；
契约依据：docs/DEPLOY.md §3-§6。

职责边界（03 §9）：本模块只做"落库与账本"，网络鉴权在 ingest_http.py，
读取投递在 DSH 适配插件。不触碰既有 MCV 四层表，新增表全部 apca_ 前缀。

双存原则：L1 存模型可见原文（content_text/content_blocks），字节级原文由
raw_pointer 指回框架本地日志；本模块不改写任何正文。
"""
from __future__ import annotations

import hashlib
import json
import time

# 事件类型白名单（03 §2.2）：模型可见事实才入 L1
ROLE_MAP = {
    "user/message": "user",
    "assistant/message": "assistant",
    "tool/call": "tool_call",
    "tool/result": "tool_result",
    "developer/message": "instruction",  # 用户拍板：归入 instruction，枚举封闭
}
META_TYPES = {"turn/start", "turn/end", "step/start", "step/end", "session/title"}
# 其余类型（system/message、request/header、llm/retry* 等）一律丢弃，凭 raw_pointer 回扩

SCHEMA = """
CREATE TABLE IF NOT EXISTS apca_envelopes (
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    content_sha256 TEXT NOT NULL,
    msg_id TEXT,
    ts INTEGER,
    ts_iso TEXT,
    type TEXT NOT NULL,
    role TEXT NOT NULL,
    content_text TEXT,
    content_blocks TEXT,          -- JSON 原样
    tool_meta TEXT,               -- JSON 原样
    surface_op TEXT,              -- JSON 原样（append / replace 区间）
    supersedes TEXT,              -- JSON 数组
    source_event_seqs TEXT,       -- JSON 数组
    surface_state TEXT DEFAULT 'current',   -- current | shadowed | log-only
    sender TEXT,
    sender_source TEXT DEFAULT 'unavailable',
    actor_agent TEXT,             -- JSON
    scope TEXT DEFAULT 'private', -- 入口层打标；缺省 private（最小可见）
    group_id TEXT,
    raw_pointer TEXT,             -- JSON {session_id, seq}
    ingested_at REAL,
    PRIMARY KEY (session_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_apca_env_role ON apca_envelopes(role);
CREATE INDEX IF NOT EXISTS idx_apca_env_surface ON apca_envelopes(session_id, surface_state);
CREATE INDEX IF NOT EXISTS idx_apca_env_scope ON apca_envelopes(scope);

CREATE TABLE IF NOT EXISTS apca_ingest_state (
    session_id TEXT PRIMARY KEY,
    through_seq INTEGER NOT NULL DEFAULT -1,
    replace_generation INTEGER NOT NULL DEFAULT 0,
    surface_digest TEXT,
    framework TEXT,
    framework_version TEXT,
    updated_at REAL
);

CREATE TABLE IF NOT EXISTS apca_summaries (
    idempotency_key TEXT PRIMARY KEY,   -- <sessionId>:<compactionId>
    session_id TEXT NOT NULL,
    compaction_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'ok',  -- ok | failed（failed 不建 L2 正文）
    summary_text TEXT,
    summary_sha256 TEXT,
    framed_text TEXT,                   -- replacement 正文（模型实际看到的版本）
    shadowed_seqs TEXT,                 -- JSON 数组（权威集合）
    shadowed_range TEXT,                -- JSON（位置区间，start 可 > end）
    shadowed_token_count INTEGER,
    time_from INTEGER,
    time_to INTEGER,
    raw_pointer TEXT,
    participants TEXT,                  -- JSON；pending_refine 时为空数组
    participants_status TEXT DEFAULT 'pending_refine',
    affairs_hint TEXT,
    affairs_status TEXT DEFAULT 'pending_refine',
    parse_mode TEXT DEFAULT 'plain',    -- structured | plain
    model_info TEXT,                    -- JSON provider/model/usage
    warnings TEXT,                      -- JSON（如 apc-json-suffix）
    refine_status TEXT DEFAULT 'pending_refine',  -- pending_refine|refined|failed
    ingested_at REAL
);
CREATE INDEX IF NOT EXISTS idx_apca_sum_session ON apca_summaries(session_id);
CREATE INDEX IF NOT EXISTS idx_apca_sum_refine ON apca_summaries(refine_status);

CREATE TABLE IF NOT EXISTS apca_ingest_errors (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT,
    seq INTEGER,
    code TEXT NOT NULL,     -- PARSE_FAIL|SCHEMA_FAIL|GATE_REJECT|PARTIAL_DROP|TIMEOUT|SEQ_CONFLICT
    detail TEXT,
    raw_pointer TEXT,       -- 修复必须从 L1 重新取料
    status TEXT DEFAULT 'open',   -- open | dispatched | fixed | manual
    created_at REAL,
    updated_at REAL
);
CREATE INDEX IF NOT EXISTS idx_apca_err_status ON apca_ingest_errors(status);
"""


class EnvelopeError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def ensure_schema(db) -> None:
    db.executescript(SCHEMA)


def canonical_sha256(content_blocks) -> str:
    """语义内容指纹：规范化 JSON（排序键、紧凑分隔）后 SHA-256。"""
    norm = json.dumps(content_blocks, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()


def _validate_envelope(env: dict) -> None:
    for field in ("session_id", "seq", "type"):
        if field not in env:
            raise EnvelopeError("INVALID_BATCH", f"envelope missing {field}")
    if not isinstance(env["seq"], int) or env["seq"] < 0:
        raise EnvelopeError("INVALID_BATCH", "seq must be non-negative int")
    if env["type"] not in ROLE_MAP and env["type"] not in META_TYPES:
        raise EnvelopeError("INVALID_BATCH", f"event type not in whitelist: {env['type']}")


def get_state(db, session_id: str) -> dict:
    row = db.execute(
        "SELECT session_id, through_seq, replace_generation, surface_digest, framework, framework_version"
        " FROM apca_ingest_state WHERE session_id=?", (session_id,)).fetchone()
    if row is None:
        return {"session_id": session_id, "through_seq": -1, "replace_generation": 0,
                "surface_digest": None, "framework": None, "framework_version": None}
    return dict(zip(("session_id", "through_seq", "replace_generation", "surface_digest",
                     "framework", "framework_version"), row))


def ingest_raw(db, payload: dict, actor: str = "ingest_http") -> dict:
    """POST /ingest/raw 的落库实现。

    幂等：(session_id, seq) 主键 + content_sha256 比对——
    三元组相同=重复投递 ack；seq 同 sha 不同=SEQ_CONFLICT（宁拒不猜，03 §3.2）。
    水位：APCA 侧单一账本（apca_ingest_state.through_seq）。
    replace：supersedes 区间标 shadowed（不删原文），受影响段待重算。
    """
    ensure_schema(db)
    session = payload.get("session") or {}
    session_id = session.get("session_id")
    batch = payload.get("batch") or {}
    items = batch.get("items") or []
    if not session_id or not items:
        raise EnvelopeError("INVALID_BATCH", "session.session_id and batch.items required")

    state = get_state(db, session_id)
    accepted, duplicates, conflicts, shadowed, dropped = [], [], [], [], 0
    max_seq = state["through_seq"]

    for env in items:
        if env.get("session_id") != session_id:
            raise EnvelopeError("INVALID_BATCH", "envelope session_id mismatch")
        etype = env.get("type", "")
        if etype not in ROLE_MAP and etype not in META_TYPES:
            dropped += 1  # 白名单外：静默丢弃并计数（客户端不应发送，服务端兜底）
            continue
        _validate_envelope(env)
        seq = env["seq"]
        blocks = env.get("content_blocks")
        sha = env.get("content_sha256") or canonical_sha256(blocks if blocks is not None else env.get("content_text", ""))

        prev = db.execute(
            "SELECT content_sha256 FROM apca_envelopes WHERE session_id=? AND seq=?",
            (session_id, seq)).fetchone()
        if prev is not None:
            if prev[0] == sha:
                duplicates.append(seq)
                continue
            conflicts.append(seq)
            db.execute(
                "INSERT INTO apca_ingest_errors(session_id,seq,code,detail,raw_pointer,created_at,updated_at)"
                " VALUES(?,?,?,?,?,?,?)",
                (session_id, seq, "SEQ_CONFLICT", f"stored={prev[0]} incoming={sha}",
                 json.dumps({"session_id": session_id, "seq": seq}), time.time(), time.time()))
            continue

        role = ROLE_MAP.get(etype, "meta")
        supersedes = env.get("supersedes") or []
        db.execute(
            "INSERT INTO apca_envelopes(session_id,seq,content_sha256,msg_id,ts,ts_iso,type,role,"
            "content_text,content_blocks,tool_meta,surface_op,supersedes,source_event_seqs,surface_state,"
            "sender,sender_source,actor_agent,scope,group_id,raw_pointer,ingested_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (session_id, seq, sha, env.get("msg_id"), env.get("ts"), env.get("ts_iso"), etype, role,
             env.get("content_text"), json.dumps(blocks, ensure_ascii=False) if blocks is not None else None,
             json.dumps(env.get("tool_meta"), ensure_ascii=False) if env.get("tool_meta") else None,
             json.dumps(env.get("surface_op"), ensure_ascii=False) if env.get("surface_op") else None,
             json.dumps(supersedes), json.dumps(env.get("source_event_seqs") or []),
             env.get("surface_state", "current"),
             env.get("sender"), env.get("sender_source", "unavailable"),
             json.dumps(env.get("actor_agent"), ensure_ascii=False) if env.get("actor_agent") else None,
             env.get("scope", "private"), env.get("group_id"),
             json.dumps(env.get("raw_pointer") or {"session_id": session_id, "seq": seq}), time.time()))
        accepted.append(seq)
        max_seq = max(max_seq, seq)

        # replace：把被取代的旧 surface 节点标 shadowed（原文保留，双存纪律）
        for old_seq in supersedes:
            db.execute(
                "UPDATE apca_envelopes SET surface_state='shadowed' WHERE session_id=? AND seq=?",
                (session_id, old_seq))
            shadowed.append(old_seq)

    if conflicts:
        db.commit()
        raise EnvelopeError("SEQ_CONFLICT", f"seq conflict at {conflicts}; reconcile required")

    gen = batch.get("generation", state["replace_generation"])
    digest = (payload.get("surface_digest") or {}).get("digest_sha256")
    src = payload.get("source") or {}
    db.execute(
        "INSERT INTO apca_ingest_state(session_id,through_seq,replace_generation,surface_digest,"
        "framework,framework_version,updated_at) VALUES(?,?,?,?,?,?,?)"
        " ON CONFLICT(session_id) DO UPDATE SET through_seq=excluded.through_seq,"
        " replace_generation=excluded.replace_generation,"
        " surface_digest=COALESCE(excluded.surface_digest, apca_ingest_state.surface_digest),"
        " framework=excluded.framework, framework_version=excluded.framework_version,"
        " updated_at=excluded.updated_at",
        (session_id, max_seq, gen, digest, src.get("framework"), src.get("version"), time.time()))
    db.commit()
    return {"ok": True,
            "accepted": {"count": len(accepted), "duplicates": len(duplicates), "dropped": dropped,
                         "through_seq": max_seq},
            "shadowed": sorted(set(shadowed)), "conflicts": [],
            "watermark": {"through_seq": max_seq, "replace_generation": gen}}


def ingest_summary(db, payload: dict, actor: str = "ingest_http") -> dict:
    """POST /ingest/summary 的落库实现（apca.summary.v1，03 §5）。

    幂等键 <sessionId>:<compactionId>；同键不同 summary.sha256 → SEQ_CONFLICT。
    status=failed 只落失败记录不建 L2 正文；空摘要 → EMPTY_SUMMARY。
    anchors 缺省 pending_refine，异步精修补（设计 §3.2）。
    """
    ensure_schema(db)
    key = payload.get("idempotencyKey")
    comp = payload.get("compaction") or {}
    summary = payload.get("summary") or {}
    src = payload.get("source") or {}
    session_id = src.get("sessionId")
    if not key or not session_id or not comp.get("compactionId"):
        raise EnvelopeError("INVALID_BATCH", "idempotencyKey/source.sessionId/compaction.compactionId required")

    status = comp.get("status", "ok")
    text = summary.get("text") or ""
    if status == "ok" and not text.strip():
        raise EnvelopeError("EMPTY_SUMMARY", "summary.text empty")
    sha = summary.get("sha256") or hashlib.sha256(text.encode("utf-8")).hexdigest()

    prev = db.execute("SELECT summary_sha256 FROM apca_summaries WHERE idempotency_key=?", (key,)).fetchone()
    if prev is not None:
        if prev[0] == sha:
            return {"ok": True, "accepted": False, "duplicate": True}
        raise EnvelopeError("SEQ_CONFLICT", "same idempotencyKey with different summary.sha256")

    rng = payload.get("range") or {}
    anchors = payload.get("anchors") or {}
    tr = anchors.get("timeRange") or {}
    parse = payload.get("parse") or {}
    db.execute(
        "INSERT INTO apca_summaries(idempotency_key,session_id,compaction_id,status,summary_text,"
        "summary_sha256,framed_text,shadowed_seqs,shadowed_range,shadowed_token_count,time_from,time_to,"
        "raw_pointer,participants,participants_status,affairs_hint,affairs_status,parse_mode,model_info,"
        "warnings,refine_status,ingested_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (key, session_id, comp["compactionId"], status, text if status == "ok" else None, sha,
         summary.get("framedText"),
         json.dumps(rng.get("shadowedSeqs") or []), json.dumps(rng.get("shadowedRange"), ensure_ascii=False),
         rng.get("shadowedTokenCount"), tr.get("from"), tr.get("to"), anchors.get("rawPointer"),
         json.dumps(anchors.get("participants") or [], ensure_ascii=False),
         anchors.get("participantsStatus", "pending_refine"),
         json.dumps(anchors.get("affairsHint"), ensure_ascii=False) if anchors.get("affairsHint") else None,
         anchors.get("affairsStatus", "pending_refine"),
         parse.get("mode", "plain"), json.dumps(payload.get("model"), ensure_ascii=False),
         json.dumps(payload.get("warnings") or [], ensure_ascii=False),
         "pending_refine" if status == "ok" else "failed", time.time()))
    db.commit()
    return {"ok": True, "accepted": True, "duplicate": False, "refine_status": "pending_refine" if status == "ok" else "failed"}


def fetch_envelope(db, session_id: str, seq: int) -> dict | None:
    """memory_fetch 的 L1 回扩：按 (session_id, seq) 取信封（含 shadowed，审计可回溯）。"""
    ensure_schema(db)
    cur = db.execute("SELECT * FROM apca_envelopes WHERE session_id=? AND seq=?", (session_id, seq))
    row = cur.fetchone()
    if row is None:
        return None
    return dict(zip([c[0] for c in cur.description], row))


def search_envelopes(db, keywords: list[str], *, session_id: str | None = None,
                     roles=("user", "assistant"), scope_allow: tuple | None = None,
                     include_shadowed: bool = False, limit: int = 50) -> list[dict]:
    """三层漏斗第 1/2 层：关键词（单词=grep，多词=AND 锁定）。纯 SQL LIKE，零 token。"""
    ensure_schema(db)
    if not keywords:
        return []
    sql = "SELECT session_id,seq,ts,role,content_text,surface_state,scope FROM apca_envelopes WHERE 1=1"
    args: list = []
    if not include_shadowed:
        sql += " AND surface_state='current'"
    if roles:
        sql += " AND role IN (%s)" % ",".join("?" * len(roles))
        args.extend(roles)
    if session_id:
        sql += " AND session_id=?"
        args.append(session_id)
    if scope_allow is not None:
        sql += " AND scope IN (%s)" % ",".join("?" * len(scope_allow))
        args.extend(scope_allow)
    for kw in keywords:
        sql += " AND content_text LIKE ?"
        args.append(f"%{kw}%")
    sql += " ORDER BY ts DESC LIMIT ?"
    args.append(limit)
    cur = db.execute(sql, args)
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def open_errors(db, limit: int = 50) -> list[dict]:
    """懒派发闭环：对话轮开始廉价查待修复队列（设计 §3.3）。"""
    ensure_schema(db)
    cur = db.execute(
        "SELECT id,session_id,seq,code,detail,raw_pointer,status,created_at"
        " FROM apca_ingest_errors WHERE status='open' ORDER BY created_at LIMIT ?", (limit,))
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]
