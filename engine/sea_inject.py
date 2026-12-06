# -*- coding: utf-8 -*-
"""“最近活动”注入块生成器。

从 L2 切片里取最近几天的可见人话，拼成一张 ≤50 行 / ≤4 KiB 的便签，
供宿主插件在会话第一步追加。只读、fail-open：任何异常都不阻塞对话。

CLI:
    python -m engine.sea_inject --root <数据目录> --caller owner \
        --scopes private,project --levels fact --channels '' \
        --days 7 --max-lines 50 --max-bytes 4096 --format text|json
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sea_query import open_readonly  # noqa: E402

TITLE = "[记忆之海·最近活动]"
FOOTER = "（共 {n} 条；细节用 memory_search / memory_fetch）"
MAX_ITEMS = 8
PER_SID = 2
ONE_LINE_CP = 80
_CTRL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


def _clean(text: str) -> str:
    text = _CTRL.sub("", text or "")
    return re.sub(r"\s+", " ", text).strip()


def _clip(text: str, n: int = ONE_LINE_CP) -> str:
    if len(text) <= n:
        return text
    return text[: max(0, n - 1)] + "…"


def _visible_sql(scopes: tuple[str, ...], levels: tuple[str, ...],
                 channels: tuple[str, ...]) -> tuple[str, list]:
    if not scopes or not levels:
        return "0", []
    sql = ("scope_id IN (%s) AND level IN (%s)"
           % (",".join("?" * len(scopes)), ",".join("?" * len(levels))))
    params: list = list(scopes) + list(levels)
    if channels:
        sql += " AND (group_id IS NULL OR group_id IN (%s))" % ",".join("?" * len(channels))
        params += list(channels)
    else:
        sql += " AND group_id IS NULL"
    return sql, params


def _render(items: list[dict]) -> str:
    lines = [TITLE]
    for it in items:
        lines.append(f"- {it['ts']} {it['one_line']}（{it['sid'][-6:]}）")
    lines.append(FOOTER.format(n=len(items)))
    return "\n".join(lines)


def build(root: str | Path, *, caller: str = "owner",
          scopes: tuple[str, ...] = ("private",),
          levels: tuple[str, ...] = ("fact",),
          channels: tuple[str, ...] = (),
          days: int = 7, max_lines: int = 50, max_bytes: int = 4096,
          now_ms: int | None = None) -> dict:
    """返回 {block, items, truncated, count}；空结果 block=''。"""
    now = int(time.time() * 1000) if now_ms is None else int(now_ms)
    since = now - max(0, int(days)) * 86_400_000
    where, params = _visible_sql(tuple(scopes), tuple(levels), tuple(channels))
    db = open_readonly(Path(root) / "mcv.db")
    try:
        rows = db.execute(
            "SELECT slice_id, sid, text, ts_end FROM apca_sea_slices"
            " WHERE status='active' AND ts_end IS NOT NULL AND ts_end>=?"
            f" AND {where} ORDER BY ts_end DESC, slice_id LIMIT 200",
            [since, *params]).fetchall()
    finally:
        db.close()

    items: list[dict] = []
    per_sid: dict[str, int] = {}
    for r in rows:
        sid = r["sid"]
        if per_sid.get(sid, 0) >= PER_SID:
            continue
        clean = _clean(r["text"])
        if not clean:
            continue
        items.append({
            "slice_id": r["slice_id"],
            "sid": sid,
            "ts": time.strftime("%m-%d", time.localtime(int(r["ts_end"]) / 1000)),
            "one_line": _clip(clean),
        })
        per_sid[sid] = per_sid.get(sid, 0) + 1
        if len(items) >= MAX_ITEMS:
            break

    truncated = len(items) >= MAX_ITEMS and len(rows) > len(items)
    if not items:
        return {"block": "", "items": [], "truncated": False, "count": 0}
    block, cut = _fit(items, int(max_lines), int(max_bytes))
    if cut:
        truncated = True
    return {"block": block, "items": items if block else [],
            "truncated": bool(truncated), "count": len(items) if block else 0}


def _fit(items: list[dict], max_lines: int, max_bytes: int) -> tuple[str, bool]:
    """超预算先删最旧条目；仍超则按行截断。标题/脚注必须保留。"""
    original = len(items)
    while True:
        block = _render(items)
        if len(block.splitlines()) <= max_lines and len(block.encode("utf-8")) <= max_bytes:
            return block, len(items) < original
        if items:
            items.pop()
            continue
        lines = block.splitlines()
        keep: list[str] = []
        used = 0
        for line in lines:
            b = len((line + "\n").encode("utf-8"))
            if used + b > max_bytes:
                break
            keep.append(line)
            used += b
        return "\n".join(keep[:max_lines]), True


def main(argv=None) -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except (AttributeError, ValueError):
        pass
    ap = argparse.ArgumentParser(description="APCA 记忆之海最近活动块（fail-open）")
    ap.add_argument("--root", required=True)
    ap.add_argument("--caller", default="owner")
    ap.add_argument("--scopes", default="private")
    ap.add_argument("--levels", default="fact")
    ap.add_argument("--channels", default="")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--max-lines", type=int, default=50)
    ap.add_argument("--max-bytes", type=int, default=4096)
    ap.add_argument("--format", choices=("text", "json"), default="text")
    args = ap.parse_args(argv)

    def csv(v: str) -> tuple[str, ...]:
        return tuple(x.strip() for x in v.split(",") if x.strip())

    try:
        res = build(args.root, caller=args.caller, scopes=csv(args.scopes),
                    levels=csv(args.levels), channels=csv(args.channels),
                    days=args.days, max_lines=args.max_lines,
                    max_bytes=args.max_bytes)
    except Exception as e:  # noqa: BLE001  fail-open：任何错误都不阻塞对话
        code = "DB_UNAVAILABLE" if isinstance(e, (sqlite3.Error, OSError)) else "INTERNAL"
        print(f"apca-inject: {code}", file=sys.stderr)
        if args.format == "json":
            print(json.dumps({"block": "", "items": [], "truncated": False,
                              "count": 0}, ensure_ascii=False))
        return 0

    if args.format == "json":
        print(json.dumps({"block": res["block"], "items": res["items"],
                          "truncated": res["truncated"], "count": res["count"]},
                         ensure_ascii=False))
    elif res["block"]:
        print(res["block"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
