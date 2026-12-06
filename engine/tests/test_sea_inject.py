# -*- coding: utf-8 -*-
"""最近活动注入块（可见性、预算、fail-open）。"""
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import sea_fixtures as fx  # noqa: E402
import sea_ingest  # noqa: E402
import sea_inject  # noqa: E402
import sea_project  # noqa: E402
import sea_schema  # noqa: E402

APP_ROOT = Path(__file__).resolve().parents[2]
NOW = fx.BASE_TS + 10_000


def _mkdb(tmp_path: Path, events, sid="s-1"):
    db = sea_schema.connect(tmp_path / "mcv.db")
    sea_ingest.archive(db, fx.batch(sid, events))
    sea_project.project(db, sid)
    db.close()


def _group_turn(group_id="g1", sid_text="群里的消息：周六团建改到下午"):
    return [
        fx.ev(0, "turn/start"),
        fx.ev(1, "user/message", [fx.text(sid_text)], source_kind="user",
              group_id=group_id),
        fx.ev(2, "assistant/message", [fx.text("收到，改到下午三点。")],
              group_id=group_id),
        fx.ev(3, "turn/end", [], reason_kind="completed"),
    ]


def test_private_visible_only_with_scope(tmp_path):
    _mkdb(tmp_path, fx.two_turn_session())
    hit = sea_inject.build(tmp_path, scopes=("private",), now_ms=NOW)
    assert "星河" in hit["block"] and hit["count"] >= 1
    miss = sea_inject.build(tmp_path, scopes=("team",), now_ms=NOW)
    assert miss["block"] == "" and miss["count"] == 0


def test_group_channel_filter(tmp_path):
    _mkdb(tmp_path, _group_turn(), sid="s-g")
    assert sea_inject.build(tmp_path, scopes=("private",), now_ms=NOW,
                            channels=())["block"] == ""
    assert "团建" in sea_inject.build(tmp_path, scopes=("private",),
                                      now_ms=NOW,
                                      channels=("g1",))["block"]


def test_days_filter(tmp_path):
    _mkdb(tmp_path, fx.two_turn_session())
    base = fx.BASE_TS + 10_000
    assert sea_inject.build(tmp_path, days=7, now_ms=base)["block"] != ""
    later = base + 40 * 86_400_000
    assert sea_inject.build(tmp_path, days=7, now_ms=later)["block"] == ""


def _many_turns(n=9):
    events: list[dict] = []
    seq = 0
    for i in range(n):
        e, seq = fx.turn(seq, f"第{i + 1}件事：报价与收款", "好")
        events += e
    return events


def test_per_session_limit_two(tmp_path):
    _mkdb(tmp_path, _many_turns(9))
    res = sea_inject.build(tmp_path, scopes=("private",), now_ms=NOW)
    assert res["count"] == 2
    assert len([i for i in res["items"] if i["sid"] == "s-1"]) == 2


def test_one_line_clipped_to_80(tmp_path):
    _mkdb(tmp_path, fx.long_session("s-3", size=500))
    res = sea_inject.build(tmp_path, scopes=("private",), now_ms=NOW)
    line = res["items"][0]["one_line"]
    assert len(line) == 80 and line.endswith("…")


def test_line_budget_truncates(tmp_path):
    _mkdb(tmp_path, _many_turns(9))
    res = sea_inject.build(tmp_path, scopes=("private",), now_ms=NOW, max_lines=3)
    assert len(res["block"].splitlines()) <= 3
    assert res["truncated"] is True


def test_json_shape(tmp_path):
    _mkdb(tmp_path, fx.two_turn_session())
    out = subprocess.run(
        [sys.executable, "-m", "engine.sea_inject", "--root", str(tmp_path), "--days", "60",
         "--format", "json"],
        cwd=APP_ROOT, capture_output=True, text=True, encoding="utf-8")
    assert out.returncode == 0
    data = json.loads(out.stdout)
    assert data["block"].startswith("[记忆之海·最近活动]")
    assert {"slice_id", "sid", "ts", "one_line"} <= set(data["items"][0])


def test_missing_db_fail_open(tmp_path):
    out = subprocess.run(
        [sys.executable, "-m", "engine.sea_inject", "--root",
         str(tmp_path / "nope")],
        cwd=APP_ROOT, capture_output=True, text=True, encoding="utf-8")
    assert out.returncode == 0
    assert out.stdout.strip() == ""
    assert "DB_UNAVAILABLE" in out.stderr

