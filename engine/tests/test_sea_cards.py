# -*- coding: utf-8 -*-
"""L3 卡片：切片 → 事件卡/实体/标签/参与 最小链路（合成数据、tmp_path，不读真实库）。"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_cards as sc  # noqa: E402
import sea_entities as se  # noqa: E402
import sea_schema  # noqa: E402

SCOPE = "private"
OTHER = "project:P1"

ALL_TABLES = (
    "apca_sea_shells",
    "apca_sea_entities",
    "apca_sea_entity_aliases",
    "apca_sea_entity_attrs",
    "apca_sea_event_tags",
    "apca_sea_event_participants",
)

RICH_TEXT = "请张总跟进圣邦微公司的售后报价，电话 13800138000，加急。"


@pytest.fixture()
def db(tmp_path):
    conn = sea_schema.connect(tmp_path / "sea.db")
    yield conn
    conn.close()


def _slice(db, slice_id, text, *, sid="s-1", scope=SCOPE, level="fact",
           ts_start=1000, ts_end=2000, status="active"):
    db.execute(
        "INSERT INTO apca_sea_slices(slice_id,sid,window_id,scope_id,level,"
        "group_id,text,chunk_hash,projection_version,status,ts_start,ts_end,created_at)"
        " VALUES(?,?,'w1',?,?,NULL,?,'h','p1',?,?,?,1.0)",
        (slice_id, sid, scope, level, text, status, ts_start, ts_end))
    db.commit()


def _counts(db) -> dict:
    return {t: int(db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
            for t in ALL_TABLES}


# ---------------------------------------------------------------- card_id

def test_card_id_deterministic_and_invalid_input():
    assert sc.card_id("slc-a") == sc.card_id("slc-a")
    assert sc.card_id("slc-a") != sc.card_id("slc-b")
    assert sc.card_id("slc-a").startswith("evt_")
    with pytest.raises(sc.CardError):
        sc.card_id("  ")
    with pytest.raises(sc.CardError):
        sc.card_id(None)


# ---------------------------------------------------------------- 结构正确

def test_structure_extraction_writes_all_six_tables(db):
    _slice(db, "slc-a", RICH_TEXT, ts_start=1000, ts_end=2000)
    res = sc.extract_cards(db)
    assert res["extractor"] == "fake-rules-v1"
    assert res["cards"] == 1 and res["errors"] == []
    assert res["entities"] == 2 and res["aliases"] == 1
    assert res["attrs"] == 1 and res["attrs_new"] == 1
    assert res["tags"] == 3 and res["participants"] == 2
    assert res["skipped_empty"] == 0

    # 事件卡（shells 锚点）：ID 由 slice_id 派生，分区/时间随切片
    shell = db.execute(
        "SELECT event_id,thread,scope_id,level,start_ts,end_ts,record_state,version"
        " FROM apca_sea_shells").fetchone()
    assert shell["event_id"] == sc.card_id("slc-a")
    assert shell["thread"] == "s-1" and shell["scope_id"] == SCOPE
    assert shell["level"] == "fact"
    assert (shell["start_ts"], shell["end_ts"]) == (1000, 2000)
    assert shell["record_state"] == "current" and shell["version"] == 1

    # 实体：人名 + 机构名；机构别名 = 去后缀简称
    ming = se.resolve_entity(db, "张总", SCOPE)
    org = se.resolve_entity(db, "圣邦微", SCOPE)  # 经别名解析
    assert ming is not None and org is not None
    assert se.get_entity(db, ming, SCOPE)["type"] == "人"
    assert se.get_entity(db, org, SCOPE)["type"] == "机构"
    assert se.get_entity(db, org, SCOPE)["canonical"] == "圣邦微公司"

    # 属性：电话挂在第一个人实体上
    cands = se.candidates_by_attr(db, "phone", "13800138000", SCOPE)
    assert [c["entity_id"] for c in cands] == [ming]
    assert cands[0]["value_type"] == "phone"
    assert cands[0]["value_norm"] == "13800138000" and cands[0]["key"] == "phone"

    # 标签：词典命中 报价/售后/加急，恰一个 primary
    tags = {r["tag"]: r["role"] for r in db.execute(
        "SELECT tag, role FROM apca_sea_event_tags WHERE event_id=?",
        (shell["event_id"],))}
    assert tags == {"报价": "primary", "售后": "secondary", "加急": "secondary"}
    src = db.execute(
        "SELECT DISTINCT source FROM apca_sea_event_tags").fetchone()[0]
    assert src == "fake-rules-v1"

    # 参与：两个实体都挂到卡上，source_ref 回指切片
    parts = db.execute(
        "SELECT entity_id, role, source_ref FROM apca_sea_event_participants"
        " WHERE event_id=? ORDER BY entity_id", (shell["event_id"],)).fetchall()
    assert [p["entity_id"] for p in parts] == sorted([ming, org])
    assert all(p["role"] == "participant" and p["source_ref"] == "slc-a"
               for p in parts)

    # 链路打通：实体时间线能查到这张卡
    tl = se.entity_timeline(db, ming, SCOPE)
    assert [x["event_id"] for x in tl] == [shell["event_id"]]


def test_custom_extractor_injection(db):
    class _Stub(sc.BaseCardExtractor):
        name = "stub"

        def __init__(self):
            self.meta_seen = None

        def extract(self, text, meta=None):
            self.meta_seen = meta
            return {
                "entities": [{"canonical": "报价单V3", "type": "文档",
                              "aliases": ["V3 报价单"],
                              "attrs": {"quote": {"value": "21.2万", "type": "text"}}}],
                # 两个 primary：第二个应被归一层降级为 secondary
                "tags": [{"tag": "报价", "role": "primary"},
                         {"tag": "重复", "role": "primary"}],
            }

    _slice(db, "slc-a", "任意文本")
    stub = _Stub()
    res = sc.extract_cards(db, extractor=stub)
    assert res["extractor"] == "stub" and res["cards"] == 1 and res["errors"] == []
    assert stub.meta_seen is not None and stub.meta_seen["slice_id"] == "slc-a"
    assert se.resolve_entity(db, "报价单V3", SCOPE) is not None
    assert se.resolve_entity(db, "V3 报价单", SCOPE) is not None
    roles = dict(db.execute(
        "SELECT tag, role FROM apca_sea_event_tags WHERE event_id=?",
        (sc.card_id("slc-a"),)).fetchall())
    assert roles == {"报价": "primary", "重复": "secondary"}
    # 缺省抽取器就是 Fake 版
    res2 = sc.extract_cards(db)
    assert res2["extractor"] == "fake-rules-v1"


# ---------------------------------------------------------------- 幂等

def test_idempotent_second_run_no_duplicate_rows(db):
    _slice(db, "slc-a", RICH_TEXT)
    _slice(db, "slc-b", "星河公司的项目部署报价。", sid="s-2")
    first = sc.extract_cards(db)
    assert first["cards"] == 2 and first["errors"] == []
    counts1 = _counts(db)
    ids1 = {t: sorted(r[0] for r in db.execute(f"SELECT "
             + ("event_id" if t == "apca_sea_shells" else
                "canonical" if t == "apca_sea_entities" else
                "alias" if t == "apca_sea_entity_aliases" else
                "tag" if t == "apca_sea_event_tags" else
                "event_id" if t == "apca_sea_event_participants" else
                "entity_id") + f" FROM {t}")) for t in ALL_TABLES}

    second = sc.extract_cards(db)
    assert second["cards"] == 2 and second["errors"] == []
    assert _counts(db) == counts1, "重跑后行数变化"
    ids2 = {t: sorted(r[0] for r in db.execute(f"SELECT "
             + ("event_id" if t == "apca_sea_shells" else
                "canonical" if t == "apca_sea_entities" else
                "alias" if t == "apca_sea_entity_aliases" else
                "tag" if t == "apca_sea_event_tags" else
                "event_id" if t == "apca_sea_event_participants" else
                "entity_id") + f" FROM {t}")) for t in ALL_TABLES}
    assert ids2 == ids1, "重跑后主键集合变化"
    # 属性同值不产生新版本：无 superseded 历史，attrs_new=0
    assert db.execute("SELECT COUNT(*) FROM apca_sea_entity_attrs"
                      " WHERE status='superseded'").fetchone()[0] == 0
    assert second["attrs_new"] == 0
    # 第三次同样稳定
    third = sc.extract_cards(db)
    assert _counts(db) == counts1 and third["errors"] == []


# ---------------------------------------------------------------- 空/脏文本

def test_empty_and_dirty_slices_do_not_crash(db):
    _slice(db, "slc-empty", "")
    _slice(db, "slc-ws", "   \n  ")
    _slice(db, "slc-dirty", "！！！###%%%@@@***")
    _slice(db, "slc-sql", "'; DROP TABLE apca_sea_entities;--")
    _slice(db, "slc-long", "字" * 5000)
    res = sc.extract_cards(db)
    assert res["errors"] == []
    assert res["skipped_empty"] == 2
    assert res["cards"] == 3  # 脏文本仍成卡，但抽不出实体/标签
    assert res["entities"] == 0 and res["tags"] == 0 and res["participants"] == 0
    # 库未被破坏：表还在、完整性 ok、脏行没被当实体
    assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert db.execute("SELECT COUNT(*) FROM apca_sea_entities").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM apca_sea_slices").fetchone()[0] == 5


def test_extractor_failure_isolated_and_bad_output(db):
    class _Flaky(sc.BaseCardExtractor):
        name = "flaky"

        def extract(self, text, meta=None):
            if "炸" in text:
                raise RuntimeError("boom")
            return None  # 非法形状（不是 dict）

    _slice(db, "s-a", "正常文本")
    _slice(db, "s-b", "爆炸了")
    _slice(db, "s-c", "又炸了")
    res = sc.extract_cards(db, extractor=_Flaky())
    codes = sorted(e["code"] for e in res["errors"])
    assert codes == ["BAD_EXTRACTION", "EXTRACTOR_FAILED", "EXTRACTOR_FAILED"]
    by_id = {e["slice_id"]: e["code"] for e in res["errors"]}
    assert by_id == {"s-a": "BAD_EXTRACTION", "s-b": "EXTRACTOR_FAILED",
                     "s-c": "EXTRACTOR_FAILED"}
    assert res["cards"] == 0  # 抽取失败的切片不落卡
    # 换回默认抽取器：同批全部成功，错误隔离不影响后续
    res2 = sc.extract_cards(db)
    assert res2["cards"] == 3 and res2["errors"] == []


# ---------------------------------------------------------------- scope 与过滤

def test_scope_isolation_and_slice_id_filter(db):
    _slice(db, "slc-p", "星河公司报价。", scope=SCOPE)
    _slice(db, "slc-o", "银河集团项目。", sid="s-2", scope=OTHER)
    res = sc.extract_cards(db)
    assert res["cards"] == 2 and res["errors"] == []
    assert se.resolve_entity(db, "星河", SCOPE) is not None
    assert se.resolve_entity(db, "星河", OTHER) is None  # 别名不跨 scope
    assert se.resolve_entity(db, "银河", OTHER) is not None
    scopes = {r[0] for r in db.execute("SELECT DISTINCT scope_id FROM apca_sea_entities")}
    assert scopes == {SCOPE, OTHER}

    # 指定 slice_ids：存在的一个 + 不存在的 → 记 SLICE_NOT_FOUND，不崩
    res2 = sc.extract_cards(db, slice_ids=["slc-p", "slc-nope"])
    assert res2["slices"] == 1 and res2["cards"] == 1
    assert res2["errors"] == [{"slice_id": "slc-nope", "code": "SLICE_NOT_FOUND",
                               "message": ""}]
    # sid 过滤
    res3 = sc.extract_cards(db, sid="s-1")
    assert res3["slices"] == 1
    # 空 slice_ids 列表：零处理、无错误
    res4 = sc.extract_cards(db, slice_ids=[])
    assert res4["slices"] == 0 and res4["cards"] == 0 and res4["errors"] == []


def test_no_slices_returns_zero_counts(db):
    res = sc.extract_cards(db)
    assert res["slices"] == 0 and res["cards"] == 0 and res["errors"] == []
    assert res["entities"] == 0 and res["tags"] == 0 and res["participants"] == 0
    assert _counts(db) == {t: 0 for t in ALL_TABLES}