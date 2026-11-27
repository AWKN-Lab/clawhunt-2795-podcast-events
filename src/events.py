"""收听埋点事件核心逻辑（ClawHunt #2795 / S6-POD-039 样品）。

纯标准库实现，对应生产形态 FastAPI + PostgreSQL 16（按月分区表
listening_events）+ 异步队列的内存等价模型。诚实说明样品边界：
样品只有内存字典与同步 flush，没有真实分区表、迁移及异步队列，
三者是交付时要接的真实实现，设计见 docs/PRODUCTION_DESIGN.md。
样品内的去重是内存字典全局去重；生产跨分区去重不能只靠 event_id
唯一索引，须走全局去重表，设计同样见 docs/PRODUCTION_DESIGN.md。

- 去重：event_id 全局唯一，同一 event_id 上报两次只入库一条。
- 清洗：heartbeat 的 played_delta_sec 截断到 35 秒。
- 批量上限：每批最多 50 条，超限整批拒绝（422）。
- 时效：丢弃 client_ts 与服务器时间相差超过 7 天的事件。
- 完成判定：进度达到时长 90% 即 complete。
- 校验：全部 12 种事件的专属字段逐项校验；非字典输入判无效
  不中断整批；布尔值与 NaN/inf 判无效；event_type 非字符串
  （列表、字典、数字、布尔值等）判无效且不抛异常；公共字段
  缺失或类型非法（event_id、session_id、episode_id、client_ts、
  page、source、user_id/anon_id）判无效。

只用虚构测试数据，不含任何真实个人信息、企业信息与客户名称。
"""

from __future__ import annotations

import math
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


def _is_finite_number(value) -> bool:
    """有限数值：int/float 接受；布尔值不算数值，NaN 与 inf 不算有效值。"""
    if isinstance(value, bool):
        return False
    if not isinstance(value, (int, float)):
        return False
    return math.isfinite(value)


def _is_nonempty_str(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


# 专属字段校验规则：事件类型 -> [(字段名, 种类)]，覆盖全部 12 种事件。
# 种类 "number"：有限数值且 >= 0；"pos_number"：有限数值且 > 0；
# 种类 "id"：非空字符串；"url"：http(s) 开头的非空字符串。
_EXTRA_SPEC = {
    "episode_view": [],
    "play_start": [("position_sec", "number")],
    "heartbeat": [("position_sec", "number"), ("played_delta_sec", "number")],
    "pause": [("position_sec", "number")],
    "seek": [("from_sec", "number"), ("to_sec", "number")],
    "complete": [("position_sec", "number"), ("duration_sec", "pos_number")],
    "chapter_click": [("chapter_id", "id"), ("position_sec", "number")],
    "related_exposure": [("related_episode_id", "id")],
    "related_click": [("related_episode_id", "id")],
    "intro_request_click": [("target_episode_id", "id")],
    "outbound_click": [("target_url", "url")],
    "subscribe_click": [("channel", "id")],
}


def _validate_extra_fields(event: dict, event_type: str) -> tuple[bool, str]:
    """校验指定事件类型的全部专属字段；缺字段或类型非法都判无效。"""
    for field, kind in _EXTRA_SPEC[event_type]:
        value = event.get(field)
        if kind == "number":
            if not _is_finite_number(value) or value < 0:
                return False, "%s invalid" % field
        elif kind == "pos_number":
            if not _is_finite_number(value) or value <= 0:
                return False, "%s invalid" % field
        elif kind == "id":
            if not _is_nonempty_str(value):
                return False, "%s invalid" % field
        elif kind == "url":
            if not _is_nonempty_str(value) or not (
                value.startswith("http://") or value.startswith("https://")
            ):
                return False, "%s invalid" % field
    return True, "ok"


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


def validate_event(event, now: datetime) -> tuple[bool, str]:
    """校验单条事件；返回 (是否有效, 原因)。

    非字典输入直接判无效，不抛异常、不中断整批；event_type 必须
    是字符串才进字典查表——列表、字典等不可哈希值直接判无效，
    不抛 TypeError；公共字段缺失或类型非法判无效；全部 12 种事件的
    专属字段逐项校验，布尔值与 NaN/inf 一律判无效。
    """
    if not isinstance(event, dict):
        return False, "event not a dict"
    event_id = event.get("event_id")
    if not _is_nonempty_str(event_id):
        return False, "event_id missing"
    event_type = event.get("event_type")
    if not isinstance(event_type, str) or event_type not in EVENT_TYPES:
        return False, "unknown event_type"
    if not _is_nonempty_str(event.get("session_id")) or not _is_nonempty_str(
        event.get("episode_id")
    ):
        return False, "session_id/episode_id missing"
    if not _is_nonempty_str(event.get("user_id")) and not _is_nonempty_str(
        event.get("anon_id")
    ):
        return False, "user_id/anon_id missing"
    if not _is_nonempty_str(event.get("page")):
        return False, "page invalid"
    source = event.get("source")
    if not isinstance(source, str) or source not in SOURCE_VALUES:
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
    ok, reason = _validate_extra_fields(event, event_type)
    if not ok:
        return False, reason
    return True, "ok"


class EventStore:
    """内存事件库：event_id 全局去重 + 按月分区计数。

    注意：这是内存字典，不是真实分区表。同一 event_id 在不同月份
    分区仍只入库一条（全局字典去重）；生产环境跨分区去重须走全局
    去重表，见 docs/PRODUCTION_DESIGN.md。
    """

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
