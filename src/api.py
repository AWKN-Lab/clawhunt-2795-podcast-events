"""批量上报接口 POST /api/mini/podcast/events 的内存等价实现。

生产形态：FastAPI 接口 + 异步队列写入 + PostgreSQL 按月分区表；
本样品只有内存字典与同步 flush，没有真实分区表、迁移及异步队列，
三者是交付时要接的真实实现，设计见 docs/PRODUCTION_DESIGN.md。
样品用同步 flush 模拟“接口先收、队列后写”的流程，响应语义一致：

- 每批最多 50 条；51 条及以上整批返回 422，不入库、不入队。
- 校验失败的单条事件被丢弃并计入 rejected，不阻塞同批其他事件。
- 非字典输入同样只计入 rejected，不中断整批。
- 同一 event_id 在同批内出现两次，第二条按去重丢弃。
- 响应体含 stored / duplicates / rejected 三项计数，可逐项核对。

P95 小于 100ms 是生产部署指标（FastAPI + PostgreSQL + 异步队列实测），
本样品不伪造耗时数字，只保证接口逻辑与状态码语义一致。
"""

from __future__ import annotations

from datetime import datetime, timezone

from src.events import MAX_BATCH, EventStore, validate_event


class EventQueue:
    """内存异步队列：submit 收批、flush 落库（样品内同步 flush）。"""

    def __init__(self, store: EventStore) -> None:
        self.store = store
        self._pending: list[dict] = []

    def submit(self, events: list[dict], now: datetime | None = None) -> tuple[int, dict]:
        """上报一批事件；返回 (HTTP 状态码, 响应体)。"""
        now = now or datetime.now(timezone.utc)
        if not isinstance(events, list):
            return 422, {
                "code": 422,
                "message": "BATCH_INVALID",
                "detail": "batch must be a list of events",
                "stored": 0,
                "duplicates": 0,
                "rejected": 0,
            }
        if len(events) > MAX_BATCH:
            return 422, {
                "code": 422,
                "message": "BATCH_TOO_LARGE",
                "detail": "batch size %d exceeds max %d" % (len(events), MAX_BATCH),
                "stored": 0,
                "duplicates": 0,
                "rejected": 0,
            }
        self._pending.extend(events)
        return self.flush(now)

    def flush(self, now: datetime) -> tuple[int, dict]:
        stored = duplicates = rejected = 0
        for event in self._pending:
            try:
                ok, reason = validate_event(event, now)
            except Exception:
                # 校验本身抛错也只丢弃该条，绝不中断整批。
                ok, reason = False, "validation error"
            if not ok:
                rejected += 1
                continue
            _, status = self.store.insert(event, now)
            if status == "duplicate":
                duplicates += 1
            else:
                stored += 1
        self._pending = []
        return 200, {
            "code": 0,
            "message": "ok",
            "stored": stored,
            "duplicates": duplicates,
            "rejected": rejected,
        }


def submit_events(events: list[dict], store: EventStore | None = None,
                  now: datetime | None = None) -> tuple[int, dict]:
    """一站式上报：新建 store（如未传入）并提交一批事件。"""
    store = store or EventStore()
    queue = EventQueue(store)
    return queue.submit(events, now)
