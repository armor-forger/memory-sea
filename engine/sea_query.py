# -*- coding: utf-8 -*-
"""五工具只读查询层。

纪律（宁可少答，不可多泄）：
- 只有一个可见性函数 `Policy.visible()`；先算可见集合，再召回/计数/排序。
  未授权 = 空集 / NOT_FOUND，不回显存在性、计数或原因。
- 连接必须以 `mode=ro` 打开；本模块绝不执行 DDL/INSERT/UPDATE/DELETE。
- `ref` 由本模块 HMAC 签发，只接受本模块签发的 ref；不暴露路径或任意 seq。
- 预算按 Unicode 码点裁剪，不截坏字符；总正文 ≤8 KiB。

已知降级：
- `event_id` / `fact_id` / `one_line` 在 L3 贝表为空时返回 None 或空串；
- `shell_get` 读 `apca_sea_shells`，C4 填充前返回空列表；
- `domain` 过滤依赖 C4 域归属，当前接受但不生效（不据此放宽权限）；
- `cooccur_search` 暂用 ASCII token + 中文 bigram 近似，C4 实体表落地后替换。
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

MAX_HINT = 80
MAX_SUMMARY = 300
MAX_EXCERPT = 500
MAX_TOTAL_BYTES = 8 * 1024
MAX_QUERY_CP = 256
REF_PREFIX = "r1"
_FORBIDDEN = {"scope", "caller_id", "agent_id", "path", "audit", "sid", "seq"}


class QueryError(Exception):
    """业务错误：INVALID_ARGUMENT 由调用方直接可见；NOT_FOUND 不附带原因。"""

    def __init__(self, code: str, message: str = ""):
        super().__init__(message or code)
        self.code = code
        self.message = message or code


@dataclass(frozen=True)
class Policy:
    """一次调用的授权快照；由受信入口按进程/凭据绑定，不接受工具参数自声明。"""
    caller: str
    scopes: frozenset[str]
    levels: frozenset[str]
    channels: frozenset[str] = frozenset()
    members: dict[str, frozenset[str]] | None = None

    def effective_scopes(self) -> tuple[str, ...]:
        out = []
        for s in sorted(self.scopes):
            m = (self.members or {}).get(s)
            if m is None or self.caller in m:
                out.append(s)
        return tuple(out)

    def visible(self, scope_id: str, level: str, group_id: str | None) -> bool:
        if scope_id not in self.scopes or level not in self.levels:
            return False
        m = (self.members or {}).get(scope_id)
        if m is not None and self.caller not in m:
            return False
        if group_id is not None and group_id not in self.channels:
            return False
        return True


def open_readonly(path: str | Path) -> sqlite3.Connection:
    """只读连接：URI mode=ro + query_only；不建表、不做迁移。"""
    p = Path(path).resolve()
    db = sqlite3.connect(f"file:{quote(str(p))}?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    return db


def _clip(text: str, n: int) -> str:
    text = text or ""
    return text if len(text) <= n else text[:n] + "…"


def _trim_bytes(text: str, max_bytes: int) -> str:
    if max_bytes <= 0:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    return raw[:max_bytes].decode("utf-8", "ignore")


def _iso(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_iso(value: str, name: str) -> int:
    if not isinstance(value, str) or not value.strip():
        raise QueryError("INVALID_ARGUMENT", f"{name} must be ISO-8601 string")
    s = value.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(s)
    except ValueError as e:
        raise QueryError("INVALID_ARGUMENT", f"{name} invalid ISO-8601") from e
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _text_arg(value, name: str) -> str:
    if not isinstance(value, str):
        raise QueryError("INVALID_ARGUMENT", f"{name} must be string")
    v = value.strip()
    if not v or len(v) > MAX_QUERY_CP:
        raise QueryError("INVALID_ARGUMENT", f"{name} must be 1..{MAX_QUERY_CP} codepoints")
    return v


def _limit_arg(value, default: int = 8) -> int:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 20:
        raise QueryError("INVALID_ARGUMENT", "limit must be int 1..20")
    return value


def _reject_unknown(tool: str, kwargs: dict) -> None:
    if kwargs:
        name = next(iter(kwargs))
        raise QueryError("INVALID_ARGUMENT", f"{tool}: unexpected argument '{name}'")
    for bad in _FORBIDDEN:
        if bad in kwargs:  # pragma: no cover - kwargs 已为空
            raise QueryError("INVALID_ARGUMENT", f"{tool}: forbidden argument '{bad}'")


def _keywords(query: str) -> list[str]:
    parts = [p for p in re.split(r"[\s,，。;；、/]+", query) if p]
    seen: list[str] = []
    for p in parts:
        if p not in seen:
            seen.append(p)
        if len(seen) >= 6:
            break
    return seen


def _snippet(text: str, terms: list[str], width: int = 40) -> str:
    body = text or ""
    pos = -1
    for t in terms:
        i = body.find(t)
        if i >= 0 and (pos < 0 or i < pos):
            pos = i
    if pos < 0:
        return _clip(body, MAX_HINT)
    start = max(0, pos - width // 2)
    piece = body[start:start + width * 2]
    return _clip(piece.strip(), MAX_HINT)


_ASCII = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{1,31}")
_CJK = re.compile(r"[\u4e00-\u9fff]{2,}")
_STOP = {"我们", "这个", "那个", "可以", "已经", "没有", "然后", "但是", "如果",
         "因为", "所以", "还是", "就是", "一个", "什么", "现在", "时候", "自己"}


def _candidate_terms(body: str) -> set[str]:
    out = {m.group(0) for m in _ASCII.finditer(body)}
    for run in _CJK.findall(body):
        for i in range(len(run) - 1):
            out.add(run[i:i + 2])
    return {w for w in out if w not in _STOP and not w.isdigit()}


class SeaQuery:
    """只读五工具。所有入口先 `Policy.visible`，再碰召回。"""

    def __init__(self, db: sqlite3.Connection, policy: Policy, *,
                 ref_key: bytes | None = None):
        self.db = db
        self.policy = policy
        self._ref_key = ref_key if ref_key is not None else self._default_key(db)

    # ---------- ref 签发/解析 ----------
    @staticmethod
    def _default_key(db: sqlite3.Connection) -> bytes:
        try:
            row = db.execute("PRAGMA database_list").fetchone()
            path = row[2] or ""
        except Exception:  # noqa: BLE001
            path = ""
        return hashlib.sha256(("apca-sea-ref:" + path).encode("utf-8")).digest()

    def issue_ref(self, sid: str, seq: int, block_no: int,
                  char_from: int, char_to: int) -> str:
        payload = json.dumps([sid, seq, block_no, char_from, char_to],
                             ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        body = base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")
        sig = hmac.new(self._ref_key, body.encode("ascii"), hashlib.sha256).hexdigest()[:16]
        return f"{REF_PREFIX}.{body}.{sig}"

    def _parse_ref(self, ref: str) -> tuple[str, int, int, int, int]:
        if not isinstance(ref, str):
            raise QueryError("INVALID_ARGUMENT", "ref must be string")
        parts = ref.split(".")
        if len(parts) != 3 or parts[0] != REF_PREFIX:
            raise QueryError("INVALID_ARGUMENT", "unknown ref format")
        body, sig = parts[1], parts[2]
        expect = hmac.new(self._ref_key, body.encode("ascii"), hashlib.sha256).hexdigest()[:16]
        if not hmac.compare_digest(sig, expect):
            raise QueryError("INVALID_ARGUMENT", "unknown ref signature")
        try:
            raw = base64.urlsafe_b64decode(body + "=" * (-len(body) % 4))
            sid, seq, block_no, cf, ct = json.loads(raw.decode("utf-8"))
        except Exception as e:  # noqa: BLE001
            raise QueryError("INVALID_ARGUMENT", "corrupt ref") from e
        if not isinstance(sid, str) or not all(
                isinstance(x, int) and x >= 0 for x in (seq, block_no, cf, ct)):
            raise QueryError("INVALID_ARGUMENT", "corrupt ref payload")
        return sid, seq, block_no, cf, ct

    # ---------- SQL 过滤 ----------
    def _scope_clause(self) -> tuple[str | None, list]:
        scopes = self.policy.effective_scopes()
        levels = tuple(sorted(self.policy.levels))
        if not scopes or not levels:
            return None, []
        clauses = ["scope_id IN (%s)" % ",".join("?" * len(scopes)),
                   "level IN (%s)" % ",".join("?" * len(levels))]
        params: list = list(scopes) + list(levels)
        if self.policy.channels:
            ch = tuple(sorted(self.policy.channels))
            clauses.append("(group_id IS NULL OR group_id IN (%s))" % ",".join("?" * len(ch)))
            params += list(ch)
        else:
            clauses.append("group_id IS NULL")
        return " AND ".join(clauses), params

    def _empty_search(self, keywords: list[str], truncated: bool = False) -> dict:
        return {"locked": False, "answer_hint": "", "keywords": keywords,
                "matches": [], "next_terms": [], "expand_options": ["summary", "excerpt"],
                "truncated": truncated}

    # ---------- memory_search ----------
    def memory_search(self, query=None, terms=None, domain=None, limit=None, **kw) -> dict:
        _reject_unknown("memory_search", kw)
        q = _text_arg(query, "query")
        lim = _limit_arg(limit)
        keywords = _keywords(q)
        if terms:
            if not isinstance(terms, list) or len(terms) > 3:
                raise QueryError("INVALID_ARGUMENT", "terms must be list of <=3 strings")
            keywords = list(dict.fromkeys(keywords + [_text_arg(t, "terms[]") for t in terms]))
        if domain is not None:
            _text_arg(domain, "domain")  # C4 前接受但不生效，绝不据此放宽权限
        where, params = self._scope_clause()
        if where is None:
            return self._empty_search(keywords)
        sql = ("SELECT slice_id, sid, text, ts_start, ts_end, scope_id, group_id"
               f" FROM apca_sea_slices WHERE status='active' AND {where}")
        for w in keywords:
            sql += " AND text LIKE ?"
            params.append(f"%{w}%")
        sql += " ORDER BY ts_end DESC, slice_id LIMIT 501"
        rows = self.db.execute(sql, params).fetchall()
        if not rows:
            return self._empty_search(keywords)
        if len(rows) > 500:
            return self._empty_search(keywords, truncated=True)
        locked = len(rows) <= 4
        matches = []
        for row in rows[:lim]:
            ref = self._first_member_ref(row["slice_id"])
            matches.append({"event_id": None, "fact_id": None, "ref": ref,
                            "one_line": _snippet(row["text"], keywords)})
        hint = ""
        if locked and matches:
            hint = matches[0]["one_line"][:MAX_HINT]
        next_terms = [] if locked else self._next_terms(rows, keywords)
        return {"locked": locked, "answer_hint": hint, "keywords": keywords,
                "matches": matches, "next_terms": next_terms,
                "expand_options": ["summary", "excerpt"],
                "truncated": len(rows) > lim}

    def _first_member_ref(self, slice_id: str) -> str | None:
        m = self.db.execute(
            "SELECT sid, seq, block_no, char_from, char_to FROM apca_sea_slice_members"
            " WHERE slice_id=? ORDER BY ordinal LIMIT 1", (slice_id,)).fetchone()
        if m is None:
            return None
        return self.issue_ref(m["sid"], m["seq"], m["block_no"],
                              m["char_from"], m["char_to"])

    def _next_terms(self, rows, keywords: list[str]) -> list[dict]:
        n = len(rows)
        buckets: dict[tuple[str, str], list] = {}
        for r in rows:
            dims = [("scope", r["scope_id"]), ("session", r["sid"])]
            if r["group_id"]:
                dims.append(("group", r["group_id"]))
            month = _iso(r["ts_end"])[:7] if r["ts_end"] else None
            if month:
                dims.append(("month", month))
            for d in dims:
                buckets.setdefault(d, []).append(r)
        scored = []
        for (dim, value), subset in buckets.items():
            k = len(subset)
            if not 0 < k < n:
                continue
            score = 4 * k * (n - k) / (n * n)
            covered = all(any(w in r["text"] for r in subset) for w in keywords)
            scored.append((-score, 0 if covered else 1, -k, value,
                           {"term": value, "dimension": dim, "count": k,
                            "coverage": "both" if covered else "single"}))
        scored.sort(key=lambda x: x[:4])
        return [s[4] for s in scored[:3]]

    # ---------- cooccur_search ----------
    def cooccur_search(self, term=None, domain=None, depth=1, limit=None, **kw) -> dict:
        _reject_unknown("cooccur_search", kw)
        t = _text_arg(term, "term")
        if depth not in (None, 1):
            raise QueryError("INVALID_ARGUMENT", "depth only supports 1")
        lim = _limit_arg(limit)
        if domain is not None:
            _text_arg(domain, "domain")
        where, params = self._scope_clause()
        if where is None:
            return {"pairs": [], "truncated": False}
        rows = self.db.execute(
            "SELECT slice_id, text FROM apca_sea_slices"
            f" WHERE status='active' AND {where} AND text LIKE ?"
            " ORDER BY ts_end DESC LIMIT 501", params + [f"%{t}%"]).fetchall()
        counts: dict[str, int] = {}
        refs: dict[str, list[str]] = {}
        for r in rows:
            for cand in _candidate_terms(r["text"]):
                if cand in t or t in cand:
                    continue
                counts[cand] = counts.get(cand, 0) + 1
                ref = self._first_member_ref(r["slice_id"])
                if ref:
                    bucket = refs.setdefault(cand, [])
                    if ref not in bucket and len(bucket) < 3:
                        bucket.append(ref)
        ordered = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))
        pairs = [{"a": t, "b": c, "count": n, "evidence_ids": refs.get(c, [])}
                 for c, n in ordered[:lim]]
        return {"pairs": pairs, "truncated": len(ordered) > lim}

    # ---------- entity_timeline ----------
    def entity_timeline(self, entity=None, from_=None, to=None, limit=None, **kw) -> dict:
        # from_ 对外名是 "from"；用别名参数避免 Python 关键字。
        if "from" in kw:
            if from_ is not None:
                raise QueryError("INVALID_ARGUMENT", "from given twice")
            from_ = kw.pop("from")
        _reject_unknown("entity_timeline", kw)
        name = _text_arg(entity, "entity")
        lim = _limit_arg(limit)
        where, params = self._scope_clause()
        if where is None:
            return {"events": [], "truncated": False}
        sql = ("SELECT slice_id, text, ts_start FROM apca_sea_slices"
               f" WHERE status='active' AND {where} AND text LIKE ?")
        params.append(f"%{name}%")
        if from_ is not None:
            sql += " AND ts_start >= ?"
            params.append(_parse_iso(from_, "from"))
        if to is not None:
            sql += " AND ts_start < ?"
            params.append(_parse_iso(to, "to"))
        sql += " ORDER BY ts_start ASC, slice_id LIMIT 501"
        rows = self.db.execute(sql, params).fetchall()
        events = [{"ts": _iso(r["ts_start"]), "event_id": None,
                   "one_line": _snippet(r["text"], [name]),
                   "ref": self._first_member_ref(r["slice_id"])}
                  for r in rows[:lim]]
        return {"events": events, "truncated": len(rows) > lim}

    # ---------- shell_get ----------
    def shell_get(self, event_id=None, domain=None, status=None, limit=None, **kw) -> dict:
        _reject_unknown("shell_get", kw)
        if (event_id is None) == (domain is None):
            raise QueryError("INVALID_ARGUMENT", "give exactly one of event_id or domain")
        lim = _limit_arg(limit)
        where, params = self._scope_clause()
        if where is None:
            return {"shells": [], "truncated": False}
        sql = ("SELECT event_id, domain_id, thread, start_ref, end_ref, start_ts, end_ts,"
               " business_status, version FROM apca_sea_shells"
               f" WHERE record_state='current' AND {where}")
        if event_id is not None:
            sql += " AND event_id=?"
            params.append(_text_arg(event_id, "event_id"))
            sql += " LIMIT 1"
        else:
            sql += " AND domain_id=?"
            params.append(_text_arg(domain, "domain"))
            if status is not None:
                sql += " AND business_status=?"
                params.append(_text_arg(status, "status"))
            sql += " ORDER BY end_ts DESC, event_id LIMIT ?"
            params.append(lim)
        rows = self.db.execute(sql, params).fetchall()
        shells = [{"event_id": r["event_id"],
                   "start": {"ts": _iso(r["start_ts"]), "one_line": "", "ref": r["start_ref"]},
                   "end": {"ts": _iso(r["end_ts"]), "one_line": "", "ref": r["end_ref"]},
                   "status": r["business_status"], "entities": [],
                   "version": r["version"]} for r in rows]
        return {"shells": shells, "truncated": len(rows) > lim}

    # ---------- memory_fetch ----------
    def memory_fetch(self, ref=None, expand="summary", limit=1, **kw) -> dict:
        _reject_unknown("memory_fetch", kw)
        if expand not in ("summary", "excerpt"):
            raise QueryError("INVALID_ARGUMENT", "expand must be summary or excerpt")
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 2:
            raise QueryError("INVALID_ARGUMENT", "limit must be 1..2")
        sid, seq, block_no, cf, ct = self._parse_ref(ref)
        ev = self.db.execute(
            "SELECT kind, final, scope_id, level, group_id FROM apca_sea_raw_events"
            " WHERE sid=? AND seq=?", (sid, seq)).fetchone()
        if ev is None or not self.policy.visible(ev["scope_id"], ev["level"], ev["group_id"]):
            raise QueryError("NOT_FOUND")
        if ev["kind"] not in ("user_talk", "agent_talk"):
            raise QueryError("NOT_FOUND")
        if ev["kind"] == "agent_talk" and not ev["final"]:
            raise QueryError("NOT_FOUND")
        blk = self.db.execute(
            "SELECT kind, text FROM apca_sea_raw_blocks WHERE sid=? AND seq=? AND block_no=?",
            (sid, seq, block_no)).fetchone()
        if blk is None or blk["kind"] != "text" or blk["text"] is None:
            raise QueryError("NOT_FOUND")
        body = blk["text"][cf:ct] if expand == "excerpt" else self._summary_for(
            sid, seq, block_no) or blk["text"]
        cap = MAX_EXCERPT if expand == "excerpt" else MAX_SUMMARY
        text = _clip(body, cap)
        used = 0
        items = []
        truncated = len(body) > cap
        for _ in range(1):
            room = MAX_TOTAL_BYTES - used
            if room <= 0:
                truncated = True
                break
            fitted = _trim_bytes(text, room)
            if fitted != text:
                truncated = True
            items.append({"text": fitted, "ref": ref, "kind": expand})
            used += len(fitted.encode("utf-8"))
        return {"items": items, "truncated": truncated}

    def _summary_for(self, sid: str, seq: int, block_no: int) -> str | None:
        row = self.db.execute(
            "SELECT s.text FROM apca_sea_slices s JOIN apca_sea_slice_members m"
            " ON m.slice_id=s.slice_id"
            " WHERE m.sid=? AND m.seq=? AND m.block_no=? AND s.status='active'"
            " ORDER BY s.ts_end DESC LIMIT 1", (sid, seq, block_no)).fetchone()
        return row["text"] if row else None
