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
- 计数口径（M11）：stored / duplicates / rejected 以实际落库为准，
  不是入队数。样品的 submit 是“入队 + 指定批次 flush”，flush 后才
  统计计数，所以响应里的 stored 等于实际入库条数；入队数只是
  “收到并放进队列的条数”，入队后校验丢弃、去重丢弃、落库失败
  的条都不计 stored。生产上接口只做校验与入队、worker 落库，
  响应计数同样按 worker 实际落库结果统计（见
  docs/PRODUCTION_DESIGN.md 第 5 节），绝不能把入队数当 stored 报；
  队列深度是另外的监控指标，不进响应计数。
- 批次回执（M15）：生产异步接口不能同时承诺“立即返回”和“未知
  的最终落库计数”。立即返回只承诺已入队数：202 Accepted，响应
  只含 batch_id 与 enqueued，不含 stored / duplicates / rejected；
  worker 落库完成后把最终计数写进批次回执，客户端凭 batch_id
  调结果查询接口 GET /api/mini/podcast/events/batches/{batch_id}
  拿最终 stored / duplicates / rejected（与死信条数），最终计数
  以回执为准。样品用内存回执表实现同一机制：submit_async 入队
  后回执为 processing 且三项计数为 None，flush_batch 模拟 worker
  完成后回执为 done 且三项计数为最终值；submit 是“入队 + 指定
  批次 flush”，worker 当场完成，所以响应与回执直接含最终计数。
- 批次回执计数隔离（M18）：submit 只 flush 本批次（flush_batch），
  不调全局 flush()，他批待落库事件不混入本批计数、不提前变 done；
  空批次也进计数循环，计数 0/0/0，回执正常变 done，不永久停留
  processing；flush_batch 同样按 batch_id 隔离。

P95 小于 100ms 是生产部署指标（FastAPI + PostgreSQL + 异步队列实测），
本样品不伪造耗时数字，只保证接口逻辑与状态码语义一致。
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from src.events import MAX_BATCH, EventStore, validate_event


class EventQueue:
    """内存异步队列：submit 收批、flush 落库（样品内同步 flush）。"""

    def __init__(self, store: EventStore) -> None:
        self.store = store
        self._pending: list[tuple[str | None, dict]] = []
        self._receipts: dict[str, dict] = {}

    def enqueue(self, events: list[dict], batch_id: str | None = None) -> int:
        """只入队、不落库，返回入队条数。

        入队数不等于落库数：入队后 flush 校验会丢弃非法条（计
        rejected），去重会丢弃重复条（计 duplicates），只有剩下的
        才计 stored；生产上 worker 落库失败进死信的条同样不计
        stored。调用方不得把这里的返回值当 stored 用。
        """
        for event in events:
            self._pending.append((batch_id, event))
        return len(events)

    def pending_count(self) -> int:
        """当前待落库（已入队、未 flush）的条数。"""
        return len(self._pending)

    def _new_receipt(self, batch_id: str, enqueued: int) -> dict:
        receipt = {
            "batch_id": batch_id,
            "status": "processing",
            "enqueued": enqueued,
            "stored": None,
            "duplicates": None,
            "rejected": None,
            "dead_letter": 0,
        }
        self._receipts[batch_id] = receipt
        return receipt

    def get_batch_receipt(self, batch_id: str) -> dict | None:
        """结果查询：凭 batch_id 查批次回执；未知 batch_id 返回 None
        （生产接口对应 404）。回执在 worker 落库完成前 status 为
        processing 且 stored / duplicates / rejected 为 None，最终
        计数以落库完成后的回执为准。"""
        receipt = self._receipts.get(batch_id)
        return dict(receipt) if receipt is not None else None

    def submit_async(self, events: list[dict], now: datetime | None = None) -> tuple[int, dict]:
        """生产异步形态：只校验与入队，立即返回 202。

        响应只承诺已入队数，只含 batch_id 与 enqueued，不含
        stored / duplicates / rejected——最终落库计数当时未知，
        不可承诺。worker 落库完成后凭 batch_id 查回执拿最终计数。
        51 条以上超限整批返回 422，不建回执、不入队。
        """
        now = now or datetime.now(timezone.utc)
        if not isinstance(events, list):
            return 422, {
                "code": 422,
                "message": "BATCH_INVALID",
                "detail": "batch must be a list of events",
            }
        if len(events) > MAX_BATCH:
            return 422, {
                "code": 422,
                "message": "BATCH_TOO_LARGE",
                "detail": "batch size %d exceeds max %d" % (len(events), MAX_BATCH),
            }
        batch_id = "batch-" + uuid.uuid4().hex
        enqueued = self.enqueue(events, batch_id)
        self._new_receipt(batch_id, enqueued)
        return 202, {
            "code": 202,
            "message": "accepted",
            "batch_id": batch_id,
            "status": "accepted",
            "enqueued": enqueued,
        }

    def submit(self, events: list[dict], now: datetime | None = None) -> tuple[int, dict]:
        """上报一批事件；返回 (HTTP 状态码, 响应体)。

        样品是“入队 + 指定批次 flush”：先 enqueue 再立即
        flush_batch(batch_id)，响应里的 stored / duplicates /
        rejected 只按本批实际落库结果统计，不是入队数，也不混入
        其他待处理批次；同时签发 batch_id 并把最终计数写进批次
        回执，凭 batch_id 可查到同一份最终计数。生产形态见
        docs/PRODUCTION_DESIGN.md 第 5 节：接口只做校验与入队、
        worker 落库，立即返回 202 只含 batch_id 与已入队数，最终
        计数凭 batch_id 查回执，不在立即返回里承诺。同步样品的
        200 只属样品路径，生产异步接口返回 202。
        """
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
        batch_id = "batch-" + uuid.uuid4().hex
        self.enqueue(events, batch_id)
        self._new_receipt(batch_id, len(events))
        # M18：只 flush 本批次，不调全局 flush()，他批计数不混入。
        _, receipt = self.flush_batch(batch_id, now)
        body = {
            "code": 0,
            "message": "ok",
            "stored": receipt["stored"],
            "duplicates": receipt["duplicates"],
            "rejected": receipt["rejected"],
            "batch_id": batch_id,
        }
        return 200, body

    def flush_batch(self, batch_id: str, now: datetime) -> tuple[int, dict]:
        """模拟 worker 落库指定批次：只 flush 该 batch_id 的待落库
        事件，完成后把最终计数写进该批次回执并返回 (200, 回执)。
        空批次也进计数循环，计数 0/0/0，回执变 done。未知 batch_id
        返回 (404, {"code": 404, "message": "BATCH_NOT_FOUND"})。"""
        if batch_id not in self._receipts:
            return 404, {"code": 404, "message": "BATCH_NOT_FOUND"}
        return 200, self._flush(now, batch_id=batch_id)

    def flush(self, now: datetime) -> tuple[int, dict]:
        """把待落库事件逐条校验并入库；返回实际落库计数。

        全局 flush：涉及的每个批次回执同步更新为 done 并写入最终
        计数。submit 不再调它（M18），只在显式要落库全部待处理
        批次时用。"""
        body = self._flush(now)
        return 200, body

    def _flush(self, now: datetime, batch_id: str | None = None) -> dict:
        counts: dict[str, dict[str, int]] = {}
        if batch_id is not None:
            # M18 空批次：无待落库事件时也要进计数循环，否则回执
            # 永久停留 processing；先占位 0/0/0，循环后变 done。
            counts.setdefault(batch_id, {"stored": 0, "duplicates": 0, "rejected": 0})
        remaining: list[tuple[str | None, dict]] = []
        for bid, event in self._pending:
            if batch_id is not None and bid != batch_id:
                remaining.append((bid, event))
                continue
            try:
                ok, reason = validate_event(event, now)
            except Exception:
                # 校验本身抛错也只丢弃该条，绝不中断整批。
                ok, reason = False, "validation error"
            slot = counts.setdefault(bid, {"stored": 0, "duplicates": 0, "rejected": 0})
            if not ok:
                slot["rejected"] += 1
                continue
            _, status = self.store.insert(event, now)
            if status == "duplicate":
                slot["duplicates"] += 1
            else:
                slot["stored"] += 1
        self._pending = remaining
        total = {"stored": 0, "duplicates": 0, "rejected": 0}
        for bid, slot in counts.items():
            for key in total:
                total[key] += slot[key]
            receipt = self._receipts.get(bid) if bid is not None else None
            if receipt is not None:
                receipt.update(
                    status="done",
                    stored=slot["stored"],
                    duplicates=slot["duplicates"],
                    rejected=slot["rejected"],
                )
        if batch_id is not None:
            receipt = self._receipts[batch_id]
            return dict(receipt)
        return {
            "code": 0,
            "message": "ok",
            "stored": total["stored"],
            "duplicates": total["duplicates"],
            "rejected": total["rejected"],
        }


def submit_events(events: list[dict], store: EventStore | None = None,
                  now: datetime | None = None) -> tuple[int, dict]:
    """一站式上报：新建 store（如未传入）并提交一批事件。"""
    store = store or EventStore()
    queue = EventQueue(store)
    return queue.submit(events, now)
