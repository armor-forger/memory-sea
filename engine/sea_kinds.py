# -*- coding: utf-8 -*-
"""事件类型 → 统一 kind。

机械映射，默认拒绝：识别不出的类型落 other，只留 L1，不进入 L2。
"""
from __future__ import annotations

KIND_USER_TALK = "user_talk"
KIND_AGENT_TALK = "agent_talk"
KIND_ARTIFACT = "artifact"
KIND_TOOL_CALL = "tool_call"
KIND_TOOL_RESULT = "tool_result"
KIND_THINKING = "thinking"
KIND_SYSTEM = "system"
KIND_INSTRUCTION = "instruction"
KIND_SUMMARY = "summary"
KIND_OTHER = "other"

L2_KINDS = frozenset({KIND_USER_TALK, KIND_AGENT_TALK})
TEXT_BLOCK_KINDS = frozenset({"text"})

_TYPE_TO_KIND = {
    "user/message": KIND_USER_TALK,
    "assistant/message": KIND_AGENT_TALK,
    "tool/call": KIND_TOOL_CALL,
    "tool/result": KIND_TOOL_RESULT,
    "developer/message": KIND_INSTRUCTION,
    "system/message": KIND_SYSTEM,
    "compaction/summary": KIND_SUMMARY,
}


def classify(event_type: str, event: dict) -> str:
    """user/message 需额外证明来自真人：source_kind=user 且非 synthetic。

    注入（runtime/schedule/compact-checkpoint）不冒充人话；证据不足时宁可不收。
    """
    kind = _TYPE_TO_KIND.get(event_type, KIND_OTHER)
    if kind == KIND_USER_TALK:
        if event.get("source_kind", "user") != "user" or event.get("synthetic"):
            return KIND_INSTRUCTION
    return kind


def is_l2_kind(kind: str) -> bool:
    return kind in L2_KINDS
