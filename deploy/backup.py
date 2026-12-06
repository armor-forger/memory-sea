#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""每日备份：SQLite online backup + 可选归档 tar.gz + 完整性校验 + 保留清理。

不直接复制活动 .db：用 SQLite backup API 取一致快照（对 WAL 安全）。
只依赖标准库；可在宿主机、容器或计划任务里跑。

用法：
    python deploy/backup.py --db __DATA_DIR__/mcv.db --out-dir __BACKUP_DIR__ \
        [--archive-dir __DATA_DIR__/archive] [--keep-days 14] [--stamp YYYYMMDD]

退出码：0 成功；2 失败（备份或校验不通过）。
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sqlite3
import sys
import tarfile
from pathlib import Path


def _fail(msg: str) -> int:
    print(f"backup FAILED: {msg}", file=sys.stderr)
    return 2


def _count_events(path: Path) -> int | None:
    try:
        con = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)
        try:
            return int(con.execute("SELECT COUNT(*) FROM apca_sea_raw_events").fetchone()[0])
        finally:
            con.close()
    except sqlite3.Error:
        return None


def backup_db(db: Path, out_dir: Path, stamp: str) -> tuple[Path, int | None]:
    out_dir.mkdir(parents=True, exist_ok=True)
    dst = out_dir / f"mcv-{stamp}.db"
    tmp = out_dir / f".mcv-{stamp}.db.tmp"
    if tmp.exists():
        tmp.unlink()

    src = sqlite3.connect(f"file:{db.resolve().as_posix()}?mode=ro", uri=True)
    try:
        dst_con = sqlite3.connect(tmp)
        try:
            src.backup(dst_con)  # 一致性快照，含 WAL 中已提交事务
            row = dst_con.execute("PRAGMA integrity_check").fetchone()
            if not row or row[0] != "ok":
                raise RuntimeError(f"integrity_check={row!r}")
        finally:
            dst_con.close()
    finally:
        src.close()

    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, dst)
    return dst, _count_events(dst)


def backup_archive(archive_dir: Path, out_dir: Path, stamp: str) -> Path | None:
    if not archive_dir.is_dir():
        return None
    dst = out_dir / f"archive-{stamp}.tar.gz"
    tmp = out_dir / f".archive-{stamp}.tar.gz.tmp"
    with tarfile.open(tmp, "w:gz") as tar:
        tar.add(str(archive_dir), arcname=archive_dir.name)
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, dst)
    return dst


def prune(out_dir: Path, keep_days: int, now: dt.datetime) -> list[Path]:
    if keep_days <= 0:
        return []
    cutoff = now.timestamp() - keep_days * 86400
    removed: list[Path] = []
    for pattern in ("mcv-*.db", "archive-*.tar.gz"):
        for path in out_dir.glob(pattern):
            try:
                if path.is_file() and path.stat().st_mtime < cutoff:
                    path.unlink()
                    removed.append(path)
            except OSError:
                continue
    return removed


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="APCA 海之记忆每日备份")
    ap.add_argument("--db", required=True, help="源库路径（mcv.db）")
    ap.add_argument("--out-dir", required=True, help="备份输出目录")
    ap.add_argument("--archive-dir", help="原始归档目录；给了就打 tar.gz")
    ap.add_argument("--keep-days", type=int, default=0,
                    help="保留天数；0=不清理（建议生产用 14）")
    ap.add_argument("--stamp", help="覆盖日期戳 YYYYMMDD（测试用）")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args(argv)

    db = Path(args.db)
    if not db.is_file():
        return _fail(f"db not found: {db}")
    out_dir = Path(args.out_dir)
    stamp = args.stamp or dt.datetime.now().strftime("%Y%m%d")

    try:
        dst, count = backup_db(db, out_dir, stamp)
    except (sqlite3.Error, RuntimeError, OSError) as exc:
        return _fail(f"{type(exc).__name__}: {exc}")

    if not args.quiet:
        size = dst.stat().st_size
        print(f"backup ok: {dst} bytes={size} integrity=ok"
              + (f" events={count}" if count is not None else ""))

    if args.archive_dir:
        try:
            arch = backup_archive(Path(args.archive_dir), out_dir, stamp)
        except (tarfile.TarError, OSError) as exc:
            return _fail(f"archive: {type(exc).__name__}: {exc}")
        if arch and not args.quiet:
            print(f"archive ok: {arch} bytes={arch.stat().st_size}")

    removed = prune(out_dir, args.keep_days, dt.datetime.now())
    if removed and not args.quiet:
        print(f"pruned {len(removed)} file(s) older than {args.keep_days}d")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
