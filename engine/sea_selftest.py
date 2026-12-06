#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""sea_selftest.py -- 部署自检 F1-F8（仅标准库，不依赖 pytest）。

在临时文件 SQLite 库里依次验证 C2/C3 的核心断言，逐条打印
    PASS f1 ...
    FAIL f1: 原因
全部通过 exit 0，否则 exit 1。

用法（在 APP 根执行）:
    <python> engine/sea_selftest.py [--keep] [--verbose]

--keep     保留临时库目录并打印路径（排障用）
--verbose  失败时打印完整 traceback
"""
from __future__ import annotations

import argparse
import shutil
import sqlite3
import sys
import tempfile
import traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

# 管道/日志里固定 UTF-8，避免中文在重定向时按本地代码页截断。
for _stream in (sys.stdout, sys.stderr):
    if hasattr(_stream, "reconfigure"):
        try:
            _stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:  # noqa: BLE001  控制台不支持时退回默认
            pass

try:
    import sea_fixtures as fx  # noqa: E402
    import sea_ingest  # noqa: E402
    import sea_project  # noqa: E402
    import sea_schema  # noqa: E402
    from ingest_envelope import ensure_schema as legacy_ensure  # noqa: E402
except Exception as exc:  # noqa: BLE001
    print(f"FAIL env: 无法导入 engine 模块（{type(exc).__name__}: {exc}）")
    raise SystemExit(1)

CHECKS: list[tuple[str, str, object]] = []


def check(fid: str, title: str):
    def deco(fn):
        CHECKS.append((fid, title, fn))
        return fn

    return deco


def _count(db: sqlite3.Connection, table: str, where: str = "", args: tuple = ()) -> int:
    sql = f"SELECT COUNT(*) FROM {table}" + (f" WHERE {where}" if where else "")
    return int(db.execute(sql, args).fetchone()[0])


def _source(fid: str) -> str:
    return f"dsh:selftest:{fid}"


@check("f1", "重放不增量")
def f1(db: sqlite3.Connection) -> str:
    sid, src = "s-f1", _source("f1")
    events = fx.two_turn_session()
    r1 = sea_ingest.archive(db, fx.batch(sid, events, source_id=src))
    assert r1["accepted"] == len(events), f"首次应接收 {len(events)} 条，实际 {r1['accepted']}"
    n1 = _count(db, "apca_sea_raw_events", "sid=?", (sid,))
    r2 = sea_ingest.archive(db, fx.batch(sid, events, source_id=src))
    assert r2["accepted"] == 0, f"重放不应增量，实际 accepted={r2['accepted']}"
    assert r2.get("duplicates") == len(events), f"重放应逐条记 duplicate，实际 {r2.get('duplicates')}"
    assert r2.get("replay") is True, "重放应标 replay=True"
    n2 = _count(db, "apca_sea_raw_events", "sid=?", (sid,))
    assert n2 == n1, f"重放后行数变化：{n1} -> {n2}"
    through = sea_ingest.current_through(db, src, sid)
    assert through == events[-1]["seq"], f"水位应为 {events[-1]['seq']}，实际 {through}"
    return f"accepted=0 duplicates={len(events)} 行数={n2} through={through}"


@check("f2", "同 seq 异内容被拒")
def f2(db: sqlite3.Connection) -> str:
    sid, src = "s-f2", _source("f2")
    events = fx.two_turn_session()
    sea_ingest.archive(db, fx.batch(sid, events, source_id=src))
    tampered = [dict(e) for e in events]
    target = int(tampered[1]["seq"])
    tampered[1] = fx.ev(target, "user/message", [fx.text("被篡改的内容")], source_kind="user")
    try:
        sea_ingest.archive(db, fx.batch(sid, tampered, source_id=src))
    except sea_ingest.SeaError as exc:
        assert exc.code == "CONTENT_CONFLICT", f"错误码应为 CONTENT_CONFLICT，实际 {exc.code}"
    else:
        raise AssertionError("同 seq 异内容未被拒绝")
    row = db.execute(
        "SELECT text FROM apca_sea_raw_blocks WHERE sid=? AND seq=? AND block_no=0",
        (sid, target)).fetchone()
    assert row is not None, "原事件块丢失"
    assert row[0] == "星河那台 UPS 售后到哪一步了？", f"原文被改动：{row[0]!r}"
    through = sea_ingest.current_through(db, src, sid)
    assert through == events[-1]["seq"], "被拒后水位不应变化"
    return f"seq={target} 拒绝且原文保持，through={through}"


@check("f3", "缺 seq 被拒")
def f3(db: sqlite3.Connection) -> str:
    sid, src = "s-f3", _source("f3")
    events = [
        fx.ev(0, "turn/start"),
        fx.ev(1, "user/message", [fx.text("hi")], source_kind="user"),
        fx.ev(3, "turn/end", [], reason_kind="completed"),
    ]
    try:
        sea_ingest.archive(db, fx.batch(sid, events, source_id=src))
    except sea_ingest.SeaError as exc:
        assert exc.code == "GAP", f"错误码应为 GAP，实际 {exc.code}"
        assert exc.detail.get("expected_from") == 2, f"应报缺 seq=2，实际 {exc.detail}"
    else:
        raise AssertionError("缺 seq 的批次未被拒绝")
    assert _count(db, "apca_sea_raw_events", "sid=?", (sid,)) == 0, "被拒批次不应落事件"
    assert _count(db, "apca_sea_raw_blocks", "sid=?", (sid,)) == 0, "被拒批次不应落块"
    assert sea_ingest.current_through(db, src, sid) == -1, "被拒后水位应仍为 -1"
    return "缺 seq=2 报 GAP，零落库、水位 -1"


@check("f4", "事务失败零残留")
def f4(db: sqlite3.Connection) -> str:
    sid, src = "s-f4", _source("f4")
    events = fx.two_turn_session()
    # 用触发器在事务中段制造真实失败：信封/块已写，回合表插入即 ABORT。
    db.execute("CREATE TRIGGER sea_f4_boom BEFORE INSERT ON apca_sea_turns"
               " BEGIN SELECT RAISE(ABORT, 'selftest: injected failure'); END")
    try:
        try:
            sea_ingest.archive(db, fx.batch(sid, events, source_id=src))
        except Exception:  # noqa: BLE001  预期失败
            pass
        else:
            raise AssertionError("注入的失败未触发")
    finally:
        db.execute("DROP TRIGGER IF EXISTS sea_f4_boom")
        db.commit()
    for table in ("apca_sea_raw_events", "apca_sea_raw_blocks", "apca_sea_turns", "apca_sea_state_v2"):
        n = _count(db, table, "sid=?", (sid,))
        assert n == 0, f"{table} 残留 {n} 行"
    assert _count(db, "apca_sea_sources", "source_id=?", (src,)) == 0, "来源行未回滚"
    # 故障移除后同一批必须成功，证明没有半提交挡路。
    r = sea_ingest.archive(db, fx.batch(sid, events, source_id=src))
    assert r["accepted"] == len(events), f"故障移除后重放应成功，实际 {r}"
    return f"注入失败后 0 残留，重放 {r['accepted']} 条成功"


@check("f5", "旧水位不续跑")
def f5(db: sqlite3.Connection) -> str:
    sid, src = "s-f5", _source("f5")
    legacy_ensure(db)  # 旧 M1 四表；只读其账本，不参与 v2
    db.execute("INSERT OR REPLACE INTO apca_ingest_state(session_id, through_seq) VALUES(?,?)",
               (sid, 354))
    db.commit()
    events = fx.two_turn_session()
    sea_ingest.archive(db, fx.batch(sid, events, source_id=src))
    through = sea_ingest.current_through(db, src, sid)
    assert through == events[-1]["seq"], \
        f"v2 水位应为 {events[-1]['seq']}，实际 {through}（疑似读了旧水位）"
    assert through != 354, "v2 水位沿用了旧账本 354"
    legacy = db.execute(
        "SELECT through_seq FROM apca_ingest_state WHERE session_id=?", (sid,)).fetchone()
    assert legacy is not None and int(legacy[0]) == 354, "旧账本被改动"
    return f"v2 through={through}，旧账本仍 354"


@check("f6", "混块只留 text")
def f6(db: sqlite3.Connection) -> str:
    sid, src = "s-f6", _source("f6")
    sea_ingest.archive(db, fx.batch(sid, fx.polluted_session(), source_id=src))
    r = sea_project.project(db, sid)
    assert r["slices"] == 1, f"应生成 1 个切片，实际 {r['slices']}"
    body = "\n".join(row[0] for row in db.execute(
        "SELECT text FROM apca_sea_slices WHERE sid=?", (sid,)))
    assert "真实需求：查星河" in body, "user 的 text 块丢失"
    assert "查到了：观察期。" in body, "最终答复的 text 块丢失"
    for banned in ("不该进 L2", "更不该进 L2", "memory_search"):
        assert banned not in body, f"污染内容进入切片：{banned}"
    members = [(int(r[0]), int(r[1])) for r in db.execute(
        "SELECT m.seq, m.block_no FROM apca_sea_slice_members m"
        " JOIN apca_sea_slices s ON s.slice_id=m.slice_id"
        " WHERE s.sid=? ORDER BY m.ordinal", (sid,))]
    assert members == [(1, 0), (2, 1)], f"成员不对：{members}"
    return f"仅 text 入切片，成员 {members}"


@check("f7", "3000 字切两块")
def f7(db: sqlite3.Connection) -> str:
    sid, src = "s-f7", _source("f7")
    sea_ingest.archive(db, fx.batch(sid, fx.long_session(size=3000), source_id=src))
    sea_project.project(db, sid)
    rows = db.execute(
        "SELECT m.seq, m.char_from, m.char_to FROM apca_sea_slice_members m"
        " JOIN apca_sea_slices s ON s.slice_id=m.slice_id"
        " WHERE s.sid=? ORDER BY m.ordinal", (sid,)).fetchall()
    pieces = [(int(r[1]), int(r[2])) for r in rows if int(r[0]) == 1]
    assert pieces == [(0, 2000), (2000, 3000)], f"切分不对：{pieces}"
    body = "\n".join(row[0] for row in db.execute(
        "SELECT text FROM apca_sea_slices WHERE sid=?", (sid,)))
    assert "丁" * 3000 in body, "拼回的正文丢字"
    assert len(body) == 3000 + 1 + len("已记下。"), f"正文长度异常：{len(body)}"
    return "2000+1000 两片，拼回不丢字"


@check("f8", "重建 ID 一致")
def f8(db: sqlite3.Connection) -> str:
    sid, src = "s-f8", _source("f8")
    sea_ingest.archive(db, fx.batch(sid, fx.two_turn_session(), source_id=src))
    first = sea_project.project(db, sid)
    sig1 = [tuple(r) for r in db.execute(
        "SELECT slice_id, chunk_hash FROM apca_sea_slices WHERE sid=? ORDER BY slice_id", (sid,))]
    second = sea_project.project(db, sid, rebuild=True)
    sig2 = [tuple(r) for r in db.execute(
        "SELECT slice_id, chunk_hash FROM apca_sea_slices WHERE sid=? ORDER BY slice_id", (sid,))]
    assert first["slice_ids"] == second["slice_ids"], "重建后 slice_id 不一致"
    assert sig1 == sig2, "重建后 chunk_hash 不一致"
    n = _count(db, "apca_sea_slices", "sid=?", (sid,))
    assert n == 1, f"重建后切片数应为 1，实际 {n}"
    return f"ID/哈希一致，{n} 个切片"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="APCA 记忆之海部署自检（F1-F8）")
    ap.add_argument("--keep", action="store_true", help="保留临时库目录并打印路径")
    ap.add_argument("--verbose", action="store_true", help="失败时打印 traceback")
    args = ap.parse_args(argv)

    tmpdir = Path(tempfile.mkdtemp(prefix="apca-sea-selftest-"))
    db_path = tmpdir / "mcv.db"
    db = sea_schema.connect(db_path)
    passed = 0
    failed: list[str] = []
    print(f"sea_selftest  python={sys.version.split()[0]}  sqlite={sqlite3.sqlite_version}"
          f"  db={db_path}")
    try:
        for fid, title, fn in CHECKS:
            try:
                evidence = fn(db)
            except AssertionError as exc:
                failed.append(fid)
                print(f"FAIL {fid}: {exc}")
                if args.verbose:
                    traceback.print_exc()
            except Exception as exc:  # noqa: BLE001  未预期异常同样算失败
                failed.append(fid)
                print(f"FAIL {fid}: {type(exc).__name__}: {exc}")
                if args.verbose:
                    traceback.print_exc()
            else:
                passed += 1
                print(f"PASS {fid} {title}" + (f" -- {evidence}" if evidence else ""))
    finally:
        db.close()

    total = len(CHECKS)
    print(f"结果: {passed}/{total} passed" + ("" if not failed else f"  失败: {','.join(failed)}"))
    if args.keep:
        print(f"临时库保留: {tmpdir}")
    else:
        shutil.rmtree(tmpdir, ignore_errors=True)
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
