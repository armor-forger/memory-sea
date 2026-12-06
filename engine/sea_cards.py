# -*- coding: utf-8 -*-
"""L3 最小链路：切片 → 事件卡 / 实体 / 标签 / 参与（FakeLLM 先行，不联网）。

定位（换窗交接 §3「L3 事件卡抽取」、DS4.1 C4 的最小可用子集）：
- 输入是 L2 切片（`apca_sea_slices`，status='active'）的文本；
- 每个非空切片 → 一张事件卡（`apca_sea_shells` 行，锚点）+ 从文本抽出的
  实体/别名/属性/标签/参与，写入 E 层五张表
  （`apca_sea_entities` / `_entity_aliases` / `_entity_attrs` /
  `_event_tags` / `_event_participants`）；
- 写入全部复用 `sea_entities` 的已验证函数（upsert/ON CONFLICT），
  本模块自己只负责 shells 锚点的 upsert；
- 抽取器走可替换接口：任何带 `extract(text, meta=None) -> dict` 的对象
  都能注入；默认 `FakeCardExtractor` 是纯规则/词典实现，**确定、不联网**。
  接真模型 = 实现同一接口（例如包一层 `refine_router.RefineRouter.refine`
  + JSON 解析），写入层不用改。

幂等策略（重跑同批切片不产生重复行）：
- `event_id` 由 `slice_id` 确定性派生（`card_id()`），重算可得同一 ID；
  shells 用 `ON CONFLICT(event_id) DO UPDATE`（只刷新 ts/updated_at，
  version 保留，给后续 CAS 留位）。
- 实体按 `(scope_id, canonical)` 唯一（`upsert_entity` INSERT OR IGNORE）；
  别名 PK `(alias, scope_id)`、标签 PK `(event_id, tag)`、参与
  PK `(event_id, entity_id, role)` 均 ON CONFLICT DO UPDATE；
  属性同值不产生新版本（`set_attr` 幂等分支）。
- 因此重复抽取只是「再 upsert 一遍」，五表 + shells 行数不变。
  注意：批量处理不是单事务（`sea_entities` 内部逐项 commit），
  中途失败会留下部分写入，但重跑收敛到同一终态（靠的仍是上面的唯一键）。

边界：
- 只读切片文本与写入上述六张表；不改旧表、不建表（schema 由
  `sea_schema.ensure` 负责）、不联网、不碰 3.38 真实数据。
- 抽取失败（抽取器抛异常 / 输出整体不是对象）→ 记稳定码错误、该切片
  不落卡；其余切片继续。单条实体/标签/属性脏数据只跳过该项。
- 错误记录只含 slice_id 与稳定码，绝不回显切片原文、SQL 或异常栈。

抽取输出形状（`extract` 返回值，经 `_normalize_extraction` 防御式校验）：
    {
      "entities": [{"canonical": str, "type": str,
                    "aliases": [str], "attrs": {key: {"value": str, "type": str}}}],
      "tags": [{"tag": str, "role": "primary"|"secondary"}],
    }
"""
from __future__ import annotations

import hashlib
import re
import sqlite3
import time
import unicodedata

import sea_entities as se

# ---------------------------------------------------------------- 常量

CARDS_VERSION = "v1"          # 参与 event_id 派生，改语义时升版
CARD_ID_PREFIX = "evt_"
DEFAULT_ENTITY_TYPE = "提及"   # 抽取器没给 type 时的兜底（event_schema 十类之外的安全值）
MAX_TEXT_CP = 256             # 与 sea_entities 对齐
MAX_KEY_CP = 128

_SHELL_UPSERT = (
    "INSERT INTO apca_sea_shells(event_id,domain_id,thread,scope_id,level,group_id,"
    "start_ref,end_ref,start_ts,end_ts,business_status,record_state,version,"
    "supersedes_event_id,created_at,updated_at)"
    " VALUES(?,NULL,?,?,?,?,NULL,NULL,?,?,NULL,'current',1,NULL,?,?)"
    " ON CONFLICT(event_id) DO UPDATE SET"
    " start_ts=excluded.start_ts, end_ts=excluded.end_ts,"
    " updated_at=excluded.updated_at"
)


class CardError(Exception):
    """本模块业务错误：`code` 稳定码（与 sea_entities.EntityError 同风格）。"""

    def __init__(self, code: str, message: str = "", detail: dict | None = None):
        super().__init__(message or code)
        self.code = code
        self.message = message or code
        self.detail = detail or {}


# ---------------------------------------------------------------- 工具

def _norm(text: str) -> str:
    """与 sea_entities._norm_text 同口径：NFKC + 折叠空白 + 去首尾。"""
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", str(text))).strip()


def card_id(slice_id: str) -> str:
    """由 slice_id 确定性派生事件卡 ID：同切片重算同 ID（跨进程稳定）。"""
    if not isinstance(slice_id, str) or not slice_id.strip():
        raise CardError(se.INVALID_ARGUMENT, "slice_id must be non-empty string")
    digest = hashlib.sha256(
        f"apca-sea-cards:{CARDS_VERSION}|{slice_id}".encode("utf-8")).hexdigest()
    return CARD_ID_PREFIX + digest[:24]


# ---------------------------------------------------------------- 抽取器接口

class BaseCardExtractor:
    """可替换抽取器接口。

    实现 `extract(text, meta=None) -> dict`（形状见模块 docstring）即可；
    抛异常或返回非 dict 由写入层兜底（记错误、不落卡），不会崩批。
    `meta` 带切片上下文（slice_id/sid/scope_id/level/group_id/ts_start/ts_end），
    真模型抽取器可用来定时间窗，默认实现忽略。
    """

    name = "base"

    def extract(self, text: str, meta: dict | None = None) -> dict:
        raise NotImplementedError


# Fake 版规则/词典（默认实现；纯本地、确定、不联网）
_PHONE_RE = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
_ORG_RE = re.compile(r"[\u4e00-\u9fa5A-Za-z0-9]{2,16}(?:公司|集团|工厂)")
_PERSON_RE = re.compile(r"[\u4e00-\u9fa5]{1,2}(?:总|经理|老师|工)")
_PERSON_STOP = frozenset({
    "员工", "工资", "工程", "施工", "人工", "重工", "动工", "竣工",
    "工单", "化工", "总包", "代工", "转包", "分包", "委托", "外包",
    "公司经理", "部门经理", "项目经理", "客户经理", "销售经理",
    "总监", "总裁",
})
# 匹配 span 前缀里的高频动词/介词，剥掉后才是专名（CJK 无词边界，规则版近似）
_STRIP_PREFIXES = (
    "麻烦", "帮我", "联系", "关于", "请", "帮", "给", "找", "问", "跟",
    "进", "行", "对", "为", "替", "就", "在", "是", "的", "了", "和",
    "与", "或", "把", "将", "令", "让",
)
_ORG_SUFFIXES = ("公司", "集团", "工厂")
_TAG_WORDS = ("报价", "售后", "投诉", "加急", "项目", "部署", "验收", "发票", "回款")


def _strip_prefix(span: str) -> str:
    changed = True
    while changed and span:
        changed = False
        for p in _STRIP_PREFIXES:
            if span.startswith(p) and len(span) - len(p) >= 2:
                span = span[len(p):]
                changed = True
                break
    return span


class FakeCardExtractor(BaseCardExtractor):
    """默认 Fake 抽取器：规则 + 小词典，确定性输出，不联网。

    规则：
    - 人：`…总/经理/老师/工` 后缀匹配（带停用词表防「员工/工程」误报）；
      先抽人并**掩掉**其 span（CJK 无词边界，防止机构匹配把人名卷进来）。
    - 机构：`…公司/集团/工厂` 后缀匹配（在掩码后的文本上），剥前缀动词；
      别名 = 去后缀简称。
    - 电话：`1[3-9]xxxxxxxxx` → 切片内第一个人实体的 phone 属性；
      没有人实体则丢弃（计数 dropped）。
    - 标签：`_TAG_WORDS` 词典按固定顺序命中即打，首个 primary、其余 secondary。
    已知不足（Fake 近似，报告有载）：无前缀词边界，长句可能漏/错切专名；
    只认第一个电话；不做金额/日期抽取。
    """

    name = "fake-rules-v1"

    def extract(self, text: str, meta: dict | None = None) -> dict:
        empty = {"entities": [], "tags": [], "dropped": 0}
        if not isinstance(text, str) or not text.strip():
            return empty
        entities: list[dict] = []
        seen: set[str] = set()
        first_person: dict | None = None
        person_spans: list[tuple[int, int]] = []

        # 1) 人（原始文本）；记下 span 供掩码
        for m in _PERSON_RE.finditer(text):
            name = _strip_prefix(m.group(0))
            if len(name) < 2 or name in seen or name in _PERSON_STOP:
                continue
            seen.add(name)
            ent = {"canonical": name, "type": "人", "aliases": [], "attrs": {}}
            entities.append(ent)
            person_spans.append((m.start(), m.end()))
            if first_person is None:
                first_person = ent

        # 2) 机构（掩码掉人 span 后的文本）
        if person_spans:
            masked = list(text)
            for s, e in person_spans:
                masked[s:e] = "\x00" * (e - s)
            scan_text = "".join(masked)
        else:
            scan_text = text
        for m in _ORG_RE.finditer(scan_text):
            name = _strip_prefix(m.group(0))
            if len(name) < 3 or name in seen:
                continue
            seen.add(name)
            ent = {"canonical": name, "type": "机构", "aliases": [], "attrs": {}}
            for suf in _ORG_SUFFIXES:
                if name.endswith(suf) and len(name) - len(suf) >= 2:
                    short = name[:-len(suf)]
                    if short not in seen:
                        ent["aliases"].append(short)
                    break
            entities.append(ent)

        dropped = 0
        pm = _PHONE_RE.search(text)
        if pm is not None:
            if first_person is not None:
                first_person["attrs"]["phone"] = {"value": pm.group(0), "type": "phone"}
            else:
                dropped += 1

        tags = [{"tag": w, "role": "primary" if i == 0 else "secondary"}
                for i, w in enumerate(_TAG_WORDS) if w in text]
        return {"entities": entities, "tags": tags, "dropped": dropped}


DEFAULT_EXTRACTOR = FakeCardExtractor()


# ---------------------------------------------------------------- 输出防御式归一

def _normalize_extraction(raw) -> tuple[dict, bool]:
    """把抽取器输出归一成安全形状；返回 (extraction, bad)。

    bad=True 仅当 raw 整体不是 dict（调用方记 BAD_EXTRACTION、不落卡）；
    局部脏数据（个别实体/标签/属性非法）只跳过该项，不整批失败。
    """
    if not isinstance(raw, dict):
        return {"entities": [], "tags": []}, True
    out_entities: list[dict] = []
    seen: set[str] = set()
    raw_entities = raw.get("entities")
    if isinstance(raw_entities, list):
        for item in raw_entities:
            if not isinstance(item, dict):
                continue
            canonical = item.get("canonical")
            if not isinstance(canonical, str):
                continue
            canon = _norm(canonical)
            if not canon or len(canon) > MAX_TEXT_CP or canon in seen:
                continue
            seen.add(canon)
            etype = item.get("type")
            etype = etype if isinstance(etype, str) and etype.strip() else DEFAULT_ENTITY_TYPE
            aliases: list[str] = []
            raw_aliases = item.get("aliases")
            if isinstance(raw_aliases, list):
                for a in raw_aliases:
                    if isinstance(a, str):
                        na = _norm(a)
                        if na and na != canon and na not in aliases:
                            aliases.append(na)
            attrs: dict[str, dict] = {}
            raw_attrs = item.get("attrs")
            if isinstance(raw_attrs, dict):
                for k, v in raw_attrs.items():
                    if not isinstance(k, str) or not k.strip() or len(k) > MAX_KEY_CP:
                        continue
                    if isinstance(v, dict):
                        val, vtype = v.get("value"), v.get("type")
                    else:
                        val, vtype = v, "text"
                    if not isinstance(val, str) or not _norm(val) or len(val) > MAX_TEXT_CP:
                        continue
                    vtype = vtype if isinstance(vtype, str) and vtype.strip() else "text"
                    attrs[k.strip()] = {"value": val, "type": vtype.strip().lower()}
            out_entities.append({"canonical": canon, "type": etype.strip(),
                                 "aliases": aliases, "attrs": attrs})
    out_tags: list[dict] = []
    seen_tags: set[str] = set()
    primary_used = False
    raw_tags = raw.get("tags")
    if isinstance(raw_tags, list):
        for item in raw_tags:
            if not isinstance(item, dict):
                continue
            tag = item.get("tag")
            if not isinstance(tag, str):
                continue
            t = _norm(tag)
            if not t or len(t) > MAX_KEY_CP or t in seen_tags:
                continue
            seen_tags.add(t)
            role = item.get("role")
            if role == "primary" and not primary_used:
                role, primary_used = "primary", True
            else:
                role = "secondary"  # 非法 role 与第二个 primary 一律降为 secondary
            out_tags.append({"tag": t, "role": role})
    return {"entities": out_entities, "tags": out_tags}, False


# ---------------------------------------------------------------- 切片读取

_SLICE_COLS = ("slice_id", "sid", "scope_id", "level", "group_id",
               "text", "ts_start", "ts_end")


def _fetch_slices(db: sqlite3.Connection, slice_ids, sid, scope_id,
                  status: str, limit) -> list[dict]:
    sql = ("SELECT " + ",".join(_SLICE_COLS) + " FROM apca_sea_slices WHERE status=?")
    params: list = [status]
    if slice_ids is not None:
        ids = [str(s) for s in slice_ids]
        if not ids:
            return []
        sql += " AND slice_id IN (" + ",".join("?" * len(ids)) + ")"
        params.extend(ids)
    if sid is not None:
        sql += " AND sid=?"
        params.append(str(sid))
    if scope_id is not None:
        sql += " AND scope_id=?"
        params.append(str(scope_id))
    sql += " ORDER BY slice_id"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(int(limit))
    rows = db.execute(sql, params).fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------- 单切片落卡

def _upsert_shell(db: sqlite3.Connection, row: dict, event_id: str, now: float) -> None:
    db.execute(_SHELL_UPSERT, (
        event_id, row["sid"], row["scope_id"], row["level"], row["group_id"],
        row["ts_start"], row["ts_end"], now, now))


def _write_entities(db: sqlite3.Connection, event_id: str, extraction: dict,
                    row: dict, acc: dict) -> None:
    scope = row["scope_id"]
    for ent in extraction["entities"]:
        try:
            eid = se.upsert_entity(db, ent["canonical"], ent["type"], scope)
            acc["entities"] += 1
            for alias in ent["aliases"]:
                se.add_alias(db, eid, alias, scope)
                acc["aliases"] += 1
            for key, spec in ent["attrs"].items():
                snap = se.set_attr(db, eid, key, spec["value"],
                                   value_type=spec["type"], scope_id=scope)
                acc["attrs"] += 1
                if snap.get("created"):
                    acc["attrs_new"] += 1
            se.link_event(db, event_id, eid, role="participant",
                          source_ref=row["slice_id"])
            acc["participants"] += 1
        except se.EntityError as exc:
            acc["errors"].append({"slice_id": row["slice_id"], "code": exc.code,
                                  "message": exc.message})


def _write_tags(db: sqlite3.Connection, event_id: str, extraction: dict,
                row: dict, extractor, acc: dict) -> None:
    for t in extraction["tags"]:
        try:
            se.add_tag(db, event_id, t["tag"], role=t["role"],
                       source=extractor.name, scope_id=row["scope_id"])
            acc["tags"] += 1
        except se.EntityError as exc:
            acc["errors"].append({"slice_id": row["slice_id"], "code": exc.code,
                                  "message": exc.message})


# ---------------------------------------------------------------- 主入口

def extract_cards(db: sqlite3.Connection, *, slice_ids=None, sid=None,
                  scope_id=None, status: str = "active", extractor=None,
                  limit=None, now: float | None = None) -> dict:
    """从 L2 切片生成 L3 事件卡与实体/标签/参与，写入六张表。

    参数：
    - `slice_ids`：只处理这些切片（缺省处理全部符合过滤条件的 active 切片）；
      不存在的 ID 记 `SLICE_NOT_FOUND` 错误，不崩。
    - `sid` / `scope_id`：追加过滤。
    - `extractor`：注入自定义抽取器（缺省 `FakeCardExtractor`）。
    - `limit`：最多处理多少个切片（按 slice_id 序）。
    返回汇总 dict（计数 + errors），errors 只含 slice_id/稳定码。
    """
    ex = extractor if extractor is not None else DEFAULT_EXTRACTOR
    ts = time.time() if now is None else float(now)
    acc = {"extractor": getattr(ex, "name", type(ex).__name__), "slices": 0,
           "cards": 0, "entities": 0, "aliases": 0, "attrs": 0, "attrs_new": 0,
           "tags": 0, "participants": 0, "skipped_empty": 0, "errors": []}
    rows = _fetch_slices(db, slice_ids, sid, scope_id, status, limit)
    acc["slices"] = len(rows)
    found = {r["slice_id"] for r in rows}
    if slice_ids is not None:
        for want in dict.fromkeys(str(s) for s in slice_ids):
            if want not in found:
                acc["errors"].append({"slice_id": want, "code": "SLICE_NOT_FOUND",
                                      "message": ""})
    for row in rows:
        text = row["text"]
        if not isinstance(text, str) or not text.strip():
            acc["skipped_empty"] += 1
            continue
        try:
            raw = ex.extract(text, meta={k: row[k] for k in
                                         ("slice_id", "sid", "scope_id", "level",
                                          "group_id", "ts_start", "ts_end")})
        except Exception as exc:  # noqa: BLE001  抽取器失败隔离到单切片
            acc["errors"].append({"slice_id": row["slice_id"],
                                  "code": "EXTRACTOR_FAILED",
                                  "message": type(exc).__name__})
            continue
        extraction, bad = _normalize_extraction(raw)
        if bad:
            acc["errors"].append({"slice_id": row["slice_id"],
                                  "code": "BAD_EXTRACTION", "message": ""})
            continue
        event_id = card_id(row["slice_id"])
        try:
            _upsert_shell(db, row, event_id, ts)
            acc["cards"] += 1
            db.commit()
            _write_entities(db, event_id, extraction, row, acc)
            _write_tags(db, event_id, extraction, row, ex, acc)
        except se.EntityError as exc:
            acc["errors"].append({"slice_id": row["slice_id"], "code": exc.code,
                                  "message": exc.message})
        except Exception as exc:  # noqa: BLE001  单切片写入失败不拖垮整批
            acc["errors"].append({"slice_id": row["slice_id"],
                                  "code": "CARD_WRITE_FAILED",
                                  "message": type(exc).__name__})
    return acc


__all__ = [
    "BaseCardExtractor", "CardError", "DEFAULT_EXTRACTOR", "FakeCardExtractor",
    "card_id", "extract_cards",
]