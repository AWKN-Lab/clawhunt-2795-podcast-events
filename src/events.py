"""收听埋点事件核心逻辑（ClawHunt #2795 / S6-POD-039 样品）。

纯标准库实现，对应生产形态 FastAPI + PostgreSQL 16（按月分区表
listening_events）+ Redis/异步队列的内存等价模型：

- 去重：event_id 全局唯一，同一 event_id 上报两次只入库一条。
- 清洗：heartbeat 的 played_delta_sec 截断到 35 秒。
- 批量上限：每批最多 50 条，超限整批拒绝（422）。
- 时效：丢弃 client_ts 与服务器时间相差超过 7 天的事件。
- 完成判定：进度达到时长 90% 即 complete。

只用虚构测试数据，不含任何真实个人信息、企业信息与客户名称。
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone

MAX_BATCH = 50
MAX_DELTA_SEC = 35
MAX_SKEW = timedelta(days=7)
HEARTBEAT_INTERVAL_SEC = 30
COMPLETE_RATIO = 0.9

# 12 种事件类型：名称 -> 触发时机说明
EVENT_TYPES = {
    "episode_view": "打开单集详情页时触发一次",
    "play_start": "点击播放、音频开始播放时触发一次",
    "heartbeat": "播放中每 30 秒触发一次，带 position_sec 与 played_delta_sec",
    "pause": "暂停播放时触发一次",
    "seek": "拖动进度条时触发一次，带 from_sec 与 to_sec",
    "complete": "播放进度达到单集时长 90% 时触发一次",
    "chapter_click": "点击章节跳转时触发一次",
    "related_exposure": "相关推荐卡片曝光时触发一次",
    "related_click": "点击相关推荐卡片时触发一次",
    "intro_request_click": "点击索要介绍（intro_request）入口时触发一次",
    "outbound_click": "点击外链跳转时触发一次",
    "subscribe_click": "点击订阅按钮时触发一次",
}

# 公共字段（每种事件都带）
COMMON_FIELDS = [
    "event_id",
    "user_id",
    "anon_id",
    "session_id",
    "episode_id",
    "client_ts",
    "page",
    "source",
]

# 各事件的专属字段（公共字段之外）
EVENT_EXTRA_FIELDS = {
    "episode_view": [],
    "play_start": ["position_sec"],
    "heartbeat": ["position_sec", "played_delta_sec"],
    "pause": ["position_sec"],
    "seek": ["from_sec", "to_sec"],
    "complete": ["position_sec", "duration_sec"],
    "chapter_click": ["chapter_id", "position_sec"],
    "related_exposure": ["related_episode_id"],
    "related_click": ["related_episode_id"],
    "intro_request_click": ["target_episode_id"],
    "outbound_click": ["target_url"],
    "subscribe_click": ["channel"],
}

SOURCE_VALUES = ("list", "share", "subscribe", "related", "external")

_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})?$")


def parse_ts(value: str) -> datetime:
    """解析 ISO 8601 时间戳；无时区时按 UTC 计。"""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def partition_table(server_ts: datetime) -> str:
    """按月分区表名：listening_events_YYYY-MM。"""
    return "listening_events_%04d-%02d" % (server_ts.year, server_ts.month)


def is_complete(position_sec: float, duration_sec: float) -> bool:
    """进度达到时长 90% 即完成。"""
    if duration_sec <= 0:
        return False
    return position_sec >= COMPLETE_RATIO * duration_sec


def truncate_delta(played_delta_sec: float) -> float:
    """心跳 played_delta_sec 截断到 35 秒。"""
    return min(played_delta_sec, MAX_DELTA_SEC)


def validate_event(event: dict, now: datetime) -> tuple[bool, str]:
    """校验单条事件；返回 (是否有效, 原因)。"""
    event_id = event.get("event_id")
    if not isinstance(event_id, str) or not event_id:
        return False, "event_id missing"
    event_type = event.get("event_type")
    if event_type not in EVENT_TYPES:
        return False, "unknown event_type"
    if not event.get("session_id") or not event.get("episode_id"):
        return False, "session_id/episode_id missing"
    if not event.get("user_id") and not event.get("anon_id"):
        return False, "user_id/anon_id missing"
    if event.get("source") not in SOURCE_VALUES:
        return False, "source invalid"
    client_ts = event.get("client_ts")
    if not isinstance(client_ts, str) or not _TS_RE.match(client_ts):
        return False, "client_ts invalid"
    try:
        client_dt = parse_ts(client_ts)
    except ValueError:
        return False, "client_ts invalid"
    if abs(now - client_dt) > MAX_SKEW:
        return False, "client_ts skew over 7 days"
    if event_type == "heartbeat":
        delta = event.get("played_delta_sec")
        if not isinstance(delta, (int, float)) or delta < 0:
            return False, "played_delta_sec invalid"
    if event_type == "seek":
        if event.get("from_sec") is None or event.get("to_sec") is None:
            return False, "seek from_sec/to_sec missing"
    return True, "ok"


class EventStore:
    """内存事件库：event_id 去重 + 按月分区计数，等价于分区表写入。"""

    def __init__(self) -> None:
        self._records: dict[str, dict] = {}
        self._partitions: dict[str, int] = {}

    def insert(self, event: dict, now: datetime) -> tuple[dict | None, str]:
        """入库一条已校验事件；重复 event_id 返回 (None, 'duplicate')。"""
        event_id = event["event_id"]
        if event_id in self._records:
            return None, "duplicate"
        stored = dict(event)
        if stored.get("event_type") == "heartbeat":
            stored["played_delta_sec"] = truncate_delta(stored["played_delta_sec"])
        stored["_partition"] = partition_table(now)
        stored["_server_ts"] = now.isoformat()
        self._records[event_id] = stored
        self._partitions[stored["_partition"]] = self._partitions.get(stored["_partition"], 0) + 1
        return stored, "stored"

    def count(self) -> int:
        return len(self._records)

    def get(self, event_id: str) -> dict | None:
        return self._records.get(event_id)

    def partition_counts(self) -> dict[str, int]:
        return dict(self._partitions)
