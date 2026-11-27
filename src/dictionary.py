"""埋点字典：12 种事件的字段说明与示例 JSON（与 docs/EVENT_DICTIONARY.md 同源）。

字典内容由本模块的 EVENT_DICTIONARY 生成文档；测试逐项核对文档覆盖
全部 12 种事件、每种都有字段说明与示例 JSON。
"""

from __future__ import annotations

from src.events import COMMON_FIELDS, EVENT_EXTRA_FIELDS, EVENT_TYPES

TRIGGERS = {
    "episode_view": "打开单集详情页",
    "play_start": "点击播放，音频开始播放",
    "heartbeat": "播放中每 30 秒一次",
    "pause": "暂停播放",
    "seek": "拖动进度条",
    "complete": "播放进度达到单集时长 90%",
    "chapter_click": "点击章节跳转",
    "related_exposure": "相关推荐卡片曝光",
    "related_click": "点击相关推荐卡片",
    "intro_request_click": "点击索要介绍入口",
    "outbound_click": "点击外链跳转",
    "subscribe_click": "点击订阅按钮",
}

EXAMPLES = {
    "episode_view": {"position_sec": 0},
    "play_start": {"position_sec": 0},
    "heartbeat": {"position_sec": 90, "played_delta_sec": 30},
    "pause": {"position_sec": 120},
    "seek": {"from_sec": 120, "to_sec": 300},
    "complete": {"position_sec": 540, "duration_sec": 600},
    "chapter_click": {"chapter_id": "ch-02", "position_sec": 180},
    "related_exposure": {"related_episode_id": "ep-1002"},
    "related_click": {"related_episode_id": "ep-1002"},
    "intro_request_click": {"target_episode_id": "ep-1003"},
    "outbound_click": {"target_url": "https://example.invalid/intro"},
    "subscribe_click": {"channel": "detail_page"},
}


def build_dictionary() -> dict:
    """生成 12 种事件的字典条目：触发时机、字段、示例 JSON。"""
    dictionary = {}
    for name in EVENT_TYPES:
        fields = list(COMMON_FIELDS) + list(EVENT_EXTRA_FIELDS[name])
        example = {
            "event_id": "evt-0001",
            "event_type": name,
            "user_id": "user-001",
            "session_id": "sess-001",
            "episode_id": "ep-1001",
            "client_ts": "2026-11-27T10:00:00Z",
            "page": "episode_detail",
            "source": "list",
        }
        example.update(EXAMPLES[name])
        dictionary[name] = {
            "trigger": TRIGGERS[name],
            "fields": fields,
            "example": example,
        }
    return dictionary


EVENT_DICTIONARY = build_dictionary()
