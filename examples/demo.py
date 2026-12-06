# -*- coding: utf-8 -*-
"""生成一个演示库（合成对话），用于快速体验与自检。

用法：python examples/demo.py <数据目录>

夹具的 ts_ms 是固定值；这里把整批事件平移到「当前时间前 1 小时」，
使 README 里的 `--days 30` 长期有效（不改动 engine/sea_fixtures.py）。
"""
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "engine"))

import sea_fixtures as fx  # noqa: E402
import sea_ingest  # noqa: E402
import sea_project  # noqa: E402
import sea_schema  # noqa: E402


def _recent_events(events: list[dict], *, hours_ago: float = 1.0) -> list[dict]:
    """把整批事件平移到「当前时间前 hours_ago 小时」附近，保持相对间隔。"""
    anchor = int(time.time() * 1000) - int(hours_ago * 3_600_000)
    delta = anchor - max(int(ev["ts_ms"]) for ev in events)
    for ev in events:
        ev["ts_ms"] = int(ev["ts_ms"]) + delta
    return events


def main() -> int:
    target = Path(sys.argv[1] if len(sys.argv) > 1 else "./demo-memory")
    target.mkdir(parents=True, exist_ok=True)
    db = sea_schema.connect(target / "mcv.db")
    try:
        sid = "demo01"
        events = _recent_events(fx.two_turn_session(sid))
        sea_ingest.archive(db, fx.batch(sid, events))
        sea_project.project(db, sid)
        print(f"demo db: {target / 'mcv.db'}")
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
