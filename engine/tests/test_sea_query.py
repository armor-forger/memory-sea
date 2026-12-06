# -*- coding: utf-8 -*-
"""五工具与唯一可见性函数（F12–F14 + 预算/参数/只读）。

全部 tmp_path 合成库；不读真实会话、不碰网络。
"""
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_fixtures as fx  # noqa: E402
import sea_query  # noqa: E402
import sea_schema  # noqa: E402
import sea_ingest  # noqa: E402
import sea_project  # noqa: E402

KEY = b"unit-test-ref-key"
SID = "s-1"


def _policy(caller="owner", scopes=("private",), levels=("fact", "inference"),
            channels=(), members=None):
    return sea_query.Policy(
        caller=caller, scopes=frozenset(scopes), levels=frozenset(levels),
        channels=frozenset(channels), members=members)


def _build(tmp_path, sessions, policy, key=KEY):
    path = tmp_path / "mcp.db"
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sea_schema.connect(path)
    for sid, events in sessions:
        sea_ingest.archive(db, fx.batch(sid, events))
        sea_project.project(db, sid)
    db.close()
    ro = sea_query.open_readonly(path)
    return sea_query.SeaQuery(ro, policy, ref_key=key), path


def _one(sid, body, *, scope="private", level="fact", group=None, ts0=None):
    evs = [
        fx.ev(0, "turn/start"),
        fx.ev(1, "user/message", [fx.text(body)], source_kind="user",
              scope_id=scope, level=level, group_id=group),
        fx.ev(2, "assistant/message", [fx.text("收到")],
              scope_id=scope, level=level, group_id=group),
        fx.ev(3, "turn/end", [], reason_kind="completed"),
    ]
    if ts0 is not None:
        for e in evs:
            e["ts_ms"] = ts0 + e["seq"] * 1000
    return evs


@pytest.fixture()
def owner(tmp_path):
    q, path = _build(tmp_path, [(SID, fx.two_turn_session(SID))], _policy())
    yield q
    q.db.close()


# ---------- 基本检索与锁定 ----------

def test_locked_answer_has_hint_ref_and_budget(owner):
    r = owner.memory_search(query="星河")
    assert r["locked"] is True
    assert len(r["matches"]) == 1
    assert r["answer_hint"] and len(r["answer_hint"]) <= 80
    assert r["matches"][0]["ref"].startswith("r1.")
    assert "星河" in r["keywords"]


def test_zero_hit_is_not_locked(owner):
    r = owner.memory_search(query="量子对撞机")
    assert r["locked"] is False and r["matches"] == [] and r["answer_hint"] == ""


def test_level_filter_applies(tmp_path):
    q, path = _build(tmp_path, [("s-i", _one("s-i", "内部推断内容", level="inference"))],
                     _policy(levels=("fact",)))
    try:
        assert q.memory_search(query="内部推断")["matches"] == []
    finally:
        q.db.close()


# ---------- F12：跨主体 ----------

def test_f12_other_subject_sees_nothing(tmp_path):
    q, path = _build(tmp_path, [(SID, fx.two_turn_session(SID))], _policy())
    ref = q.memory_search(query="星河")["matches"][0]["ref"]
    q.db.close()
    ro = sea_query.open_readonly(path)
    bob = sea_query.SeaQuery(
        ro, _policy(caller="bob", members={"private": frozenset({"alice"})}),
        ref_key=KEY)
    try:
        r = bob.memory_search(query="星河")
        assert r["matches"] == [] and r["next_terms"] == []
        assert bob.entity_timeline(entity="星河")["events"] == []
        with pytest.raises(sea_query.QueryError) as ei:
            bob.memory_fetch(ref=ref, expand="excerpt")
        assert ei.value.code == "NOT_FOUND"  # 不回显为何被拒
    finally:
        bob.db.close()


# ---------- F13：群频道 ----------

def _group_policy(**kw):
    return _policy(scopes=("project:P1",), **kw)


def test_f13_group_channel_filtered(tmp_path):
    q, path = _build(tmp_path, [("s-g", _one("s-g", "机房巡检完成", scope="project:P1",
                                             group="g1"))], _group_policy())
    try:
        assert q.memory_search(query="巡检")["matches"] == []
        assert q.memory_search(query="巡检")["next_terms"] == []
    finally:
        q.db.close()
    q2, path2 = _build(tmp_path / "g2", [("s-g", _one("s-g", "机房巡检完成",
                                                      scope="project:P1", group="g1"))],
                       _group_policy(channels=("g1",)))
    try:
        r = q2.memory_search(query="巡检")
        assert r["locked"] is True and len(r["matches"]) == 1
    finally:
        q2.db.close()


# ---------- F14：撤权后旧 ref ----------

def test_f14_ref_dies_after_revoke(tmp_path):
    q, path = _build(tmp_path, [(SID, fx.two_turn_session(SID))], _policy())
    ref = q.memory_search(query="星河")["matches"][0]["ref"]
    q.db.close()
    ro = sea_query.open_readonly(path)
    revoked = sea_query.SeaQuery(ro, _policy(scopes=()), ref_key=KEY)
    try:
        with pytest.raises(sea_query.QueryError) as ei:
            revoked.memory_fetch(ref=ref, expand="summary")
        assert ei.value.code == "NOT_FOUND"
    finally:
        revoked.db.close()


# ---------- 工具/思考/中间答复不可展开 ----------

def test_reasoning_and_tool_blocks_never_expand(tmp_path):
    q, path = _build(tmp_path, [("s-2", fx.polluted_session("s-2"))], _policy())
    try:
        ref = q.memory_search(query="真实需求")["matches"][0]["ref"]
        out = q.memory_fetch(ref=ref, expand="excerpt")
        text = out["items"][0]["text"]
        assert "真实需求" in text
        assert "不该进 L2" not in text          # reasoning 块
        assert "memory_search" not in text       # tool_call 块
        forged = q.issue_ref("s-2", 1, 1, 0, 6)  # 指向 reasoning 块
        with pytest.raises(sea_query.QueryError):
            q.memory_fetch(ref=forged, expand="excerpt")
    finally:
        q.db.close()


def test_non_final_assistant_not_expandable(tmp_path):
    q, path = _build(tmp_path, [(SID, fx.two_turn_session(SID))], _policy())
    try:
        ref = q.issue_ref(SID, 2, 1, 0, 4)  # seq2 是中间说明，final=0
        with pytest.raises(sea_query.QueryError) as ei:
            q.memory_fetch(ref=ref, expand="excerpt")
        assert ei.value.code == "NOT_FOUND"
    finally:
        q.db.close()


# ---------- 预算与截断 ----------

def test_summary_and_excerpt_clipped(tmp_path):
    q, path = _build(tmp_path, [("s-3", fx.long_session("s-3", size=3000))], _policy())
    try:
        ref = q.memory_search(query="字")["matches"][0]["ref"]
        s = q.memory_fetch(ref=ref, expand="summary")
        assert len(s["items"][0]["text"]) <= 301 and s["truncated"] is True
        e = q.memory_fetch(ref=ref, expand="excerpt")
        assert len(e["items"][0]["text"]) <= 501
        assert len(e["items"][0]["text"].encode("utf-8")) <= sea_query.MAX_TOTAL_BYTES
    finally:
        q.db.close()


# ---------- 参数白名单 ----------

@pytest.mark.parametrize("call,code", [
    (lambda q: q.memory_search(query="x", scope="public"), "INVALID_ARGUMENT"),
    (lambda q: q.memory_search(query=""), "INVALID_ARGUMENT"),
    (lambda q: q.memory_search(query="x" * 300), "INVALID_ARGUMENT"),
    (lambda q: q.memory_search(query="x", limit=0), "INVALID_ARGUMENT"),
    (lambda q: q.memory_search(query="x", limit=21), "INVALID_ARGUMENT"),
    (lambda q: q.cooccur_search(term="x", depth=2), "INVALID_ARGUMENT"),
    (lambda q: q.memory_fetch(ref="r1.bad.sig", expand="excerpt"), "INVALID_ARGUMENT"),
    (lambda q: q.memory_fetch(ref="r1.bad.sig", expand="raw"), "INVALID_ARGUMENT"),
    (lambda q: q.shell_get(), "INVALID_ARGUMENT"),
    (lambda q: q.shell_get(event_id="e1", domain="work"), "INVALID_ARGUMENT"),
    (lambda q: q.entity_timeline(entity="x", **{"from": "not-a-date"}), "INVALID_ARGUMENT"),
])
def test_invalid_arguments(owner, call, code):
    with pytest.raises(sea_query.QueryError) as ei:
        call(owner)
    assert ei.value.code == code


def test_ref_signed_by_another_key_rejected(owner, tmp_path):
    other = sea_query.SeaQuery(owner.db, _policy(), ref_key=b"another-key")
    with pytest.raises(sea_query.QueryError) as ei:
        other.memory_fetch(ref=owner.issue_ref(SID, 1, 0, 0, 5), expand="excerpt")
    assert ei.value.code == "INVALID_ARGUMENT"


# ---------- 只读连接 ----------

def test_readonly_connection_rejects_writes(tmp_path):
    q, path = _build(tmp_path, [(SID, fx.two_turn_session(SID))], _policy())
    q.db.close()
    ro = sea_query.open_readonly(path)
    try:
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("DELETE FROM apca_sea_slices")
            ro.commit()
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("INSERT INTO apca_sea_slices(slice_id,sid,window_id,scope_id,"
                       "level,text,chunk_hash,projection_version,created_at)"
                       " VALUES('x','s','w','private','fact','t','h','p',0)")
            ro.commit()
    finally:
        ro.close()


# ---------- next_terms ----------

def test_next_terms_use_real_values_without_leak(tmp_path):
    sessions = [(f"s{n}", _one(f"s{n}", f"星河项目{n}进度")) for n in range(5)]
    q, path = _build(tmp_path, sessions, _policy())
    try:
        r = q.memory_search(query="星河")
        assert r["locked"] is False
        assert len(r["matches"]) == 5
        assert 1 <= len(r["next_terms"]) <= 3
        for t in r["next_terms"]:
            assert 0 < t["count"] < 5
            assert t["dimension"] in ("scope", "session", "group", "month")
            assert t["coverage"] in ("both", "single")
    finally:
        q.db.close()


# ---------- 时间线 ----------

def test_timeline_sorted_and_time_filtered(tmp_path):
    old = _one("s-old", "星河旧事件", ts0=fx.BASE_TS - 10_000)
    new = _one("s-new", "星河新事件", ts0=fx.BASE_TS + 10_000)
    q, path = _build(tmp_path, [("s-old", old), ("s-new", new)], _policy())
    try:
        r = q.entity_timeline(entity="星河")
        assert [e["ts"] for e in r["events"]] == sorted(e["ts"] for e in r["events"])
        assert len(r["events"]) == 2
        cut = r["events"][1]["ts"]
        r2 = q.entity_timeline(entity="星河", **{"from": cut})
        assert len(r2["events"]) == 1 and r2["events"][0]["ts"] == cut
    finally:
        q.db.close()


# ---------- 共现（近似实现） ----------

def test_cooccur_returns_pairs_with_refs(tmp_path):
    q, path = _build(tmp_path, [("s-c", _one("s-c", "星河 阿明"))], _policy())
    try:
        r = q.cooccur_search(term="星河", limit=20)
        names = {p["b"] for p in r["pairs"]}
        assert "阿明" in names
        pair = next(p for p in r["pairs"] if p["b"] == "阿明")
        assert pair["count"] >= 1
        assert pair["evidence_ids"] and pair["evidence_ids"][0].startswith("r1.")
    finally:
        q.db.close()


# ---------- shell_get ----------

def _insert_shell(db, event_id, domain_id, scope_id, group=None):
    db.execute(
        "INSERT INTO apca_sea_shells(event_id,domain_id,thread,scope_id,level,group_id,"
        "start_ref,end_ref,start_ts,end_ts,business_status,record_state,version,"
        "created_at,updated_at) VALUES(?,?,?,?,? ,?,?,?,?,?,?,?,?,?,?)",
        (event_id, domain_id, "t", scope_id, "fact", group, None, None,
         fx.BASE_TS, fx.BASE_TS + 1000, "观察期", "current", 1, 0, 0))


def test_shell_visibility_and_unknown_id_same_shape(tmp_path):
    path = tmp_path / "mcp.db"
    db = sea_schema.connect(path)
    _insert_shell(db, "sh-private", "work", "private")
    _insert_shell(db, "sh-project", "work", "project:P1")
    db.commit()
    db.close()
    ro = sea_query.open_readonly(path)
    q = sea_query.SeaQuery(ro, _policy(scopes=("private",)), ref_key=KEY)
    try:
        listed = q.shell_get(domain="work")
        assert [s["event_id"] for s in listed["shells"]] == ["sh-private"]
        assert q.shell_get(event_id="sh-project")["shells"] == []
        # 无权与不存在同形：都是空列表、无原因
        assert q.shell_get(event_id="no-such")["shells"] == []
    finally:
        q.db.close()
