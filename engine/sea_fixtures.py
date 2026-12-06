# -*- coding: utf-8 -*-
"""合成夹具：给 ingest/project 测试与 sea_selftest 共用（不碰真实会话）。"""
from __future__ import annotations

SCHEMA = "apca.ingest.v2/1"
BASE_TS = 1_794_285_000_000


def ev(seq: int, etype: str, blocks=None, **kw) -> dict:
    d = {"seq": seq, "ts_ms": BASE_TS + seq * 1000, "type": etype, "blocks": blocks or []}
    d.update(kw)
    return d


def text(t: str) -> dict:
    return {"kind": "text", "text": t}


def reasoning(t: str = "内部推理") -> dict:
    return {"kind": "reasoning", "text": t}


def tool_call_block(name: str) -> dict:
    return {"kind": "tool_call", "name": name}


def tool_result_block(t: str = "工具输出") -> dict:
    return {"kind": "tool_result", "text": t}


def turn(start: int, user_text: str, final_text: str | None, *,
         intermediate: str | None = None, tool: str | None = None,
         end: str = "completed", scope_id: str = "private",
         level: str = "fact") -> tuple[list[dict], int]:
    """一个完整回合：start → user → [中间说明] → [工具] → final → end。"""
    seq = start
    out: list[dict] = [ev(seq, "turn/start")]
    seq += 1
    out.append(ev(seq, "user/message", [text(user_text)], source_kind="user",
                  scope_id=scope_id, level=level))
    seq += 1
    if intermediate:
        out.append(ev(seq, "assistant/message",
                      [reasoning("中间思考"), text(intermediate)],
                      scope_id=scope_id, level=level))
        seq += 1
    if tool:
        out.append(ev(seq, "tool/call", [tool_call_block(tool)], tool_name=tool,
                      scope_id=scope_id, level=level))
        seq += 1
        out.append(ev(seq, "tool/result", [tool_result_block(f"{tool} 的结果")],
                      scope_id=scope_id, level=level))
        seq += 1
    if final_text is not None:
        out.append(ev(seq, "assistant/message",
                      [reasoning("最终推理"), text(final_text)],
                      scope_id=scope_id, level=level))
        seq += 1
    out.append(ev(seq, "turn/end", [], reason_kind=end))
    seq += 1
    return out, seq


def batch(sid: str, events: list[dict], *, source_id: str = "demo:test:local",
          expected_through: int | None = None) -> dict:
    p = {
        "schema": SCHEMA,
        "source": {"source_id": source_id, "framework": "dsh",
                   "version": "0.1.0", "format_version": 4,
                   "adapter": "fixture/0.1"},
        "sid": sid,
        "from_seq": events[0]["seq"],
        "through_seq": events[-1]["seq"],
        "archive": {"object_id": f"obj-{sid}-{events[0]['seq']}",
                    "sha256": "0" * 64},
        "events": events,
    }
    if expected_through is not None:
        p["expected_through"] = expected_through
    return p


def two_turn_session(sid: str = "s-1") -> list[dict]:
    """两个完成的回合：第一轮含工具，第二轮含中间说明。合为一个连续批次。"""
    e1, nxt = turn(0, "星河那台 UPS 售后到哪一步了？",
                   "还在观察期，阿明建议再观察 30 天。",
                   intermediate="我先查一下记录。", tool="memory_search")
    e2, _ = turn(nxt, "那报价 C 是多少？", "C 版是 21 万。")
    return e1 + e2


def polluted_session(sid: str = "s-2") -> list[dict]:
    """一条消息混有 text/reasoning/tool-call；最终答复也混 reasoning。"""
    events = [
        ev(0, "turn/start"),
        ev(1, "user/message",
           [text("真实需求：查星河"), reasoning("不该进 L2 的思考"),
            tool_call_block("memory_search")], source_kind="user"),
        ev(2, "assistant/message",
           [reasoning("更不该进 L2"), text("查到了：观察期。")]),
        ev(3, "turn/end", [], reason_kind="completed"),
    ]
    return events


def long_session(sid: str = "s-3", size: int = 3000) -> list[dict]:
    body = "丁" * size
    return turn(0, body, "已记下。", end="completed")[0]
