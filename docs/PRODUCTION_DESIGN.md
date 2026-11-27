# 交付设计：分区表、迁移、异步队列与跨分区去重

ClawHunt #2795 / S6-POD-039 样品仓的诚实边界与交付实现设计。

## 1. 样品现状（M4 修正声明）

样品只有内存字典与同步 flush，没有真实分区表、迁移及异步队列：

- 去重与存储：`EventStore` 是进程内内存字典（`_records`），分区只是
  按月计数的字典（`_partitions`），不是 PostgreSQL 分区表。
- 写入：`EventQueue.submit` 调 `flush_batch(batch_id)` 指定批次
  落库，不调全局 `flush`，没有消息队列、没有 worker、没有重试
  与死信。
- 迁移：仓内没有任何 Alembic 迁移文件。

以上三项是交付时要接的真实实现，不是样品已实装的功能。样品证明的
是接口语义（去重、截断、批量上限、超时丢弃、字典覆盖）与校验规则，
不证明生产落库与队列行为。

## 2. 按月分区表设计

父表 `listening_events` 按 `server_ts` 的月份 RANGE 分区，分区键
必须进表定义，查询与写入都按分区键路由：

```sql
CREATE TABLE listening_events (
    event_id       TEXT NOT NULL,
    event_type     TEXT NOT NULL,
    user_id        TEXT,
    anon_id        TEXT,
    session_id     TEXT NOT NULL,
    episode_id     TEXT NOT NULL,
    client_ts      TIMESTAMPTZ NOT NULL,
    server_ts      TIMESTAMPTZ NOT NULL,
    page           TEXT NOT NULL,
    source         TEXT NOT NULL,
    position_sec   DOUBLE PRECISION,
    played_delta_sec DOUBLE PRECISION,
    from_sec       DOUBLE PRECISION,
    to_sec         DOUBLE PRECISION,
    duration_sec   DOUBLE PRECISION,
    chapter_id     TEXT,
    related_episode_id TEXT,
    target_episode_id  TEXT,
    target_url     TEXT,
    channel        TEXT,
    payload        JSONB NOT NULL,
    PRIMARY KEY (event_id, server_ts)
) PARTITION BY RANGE (server_ts);

CREATE TABLE listening_events_2026_11
    PARTITION OF listening_events
    FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
```

分区按 `server_ts`（服务器入库时间）的月份划分，与样品
`partition_table(now)` 的表名规则一致；`client_ts` 只做 7 天时效
校验，不做分区键（客户端时钟不可信）。

## 3. 迁移计划（Alembic）

1. 迁移 0001：建父表 `listening_events`（含复合主键
   `(event_id, server_ts)`，见第 4 节为什么不能只靠 event_id
   唯一索引）。
2. 迁移 0002：建全局去重表 `event_dedup`（第 4 节）。
3. 迁移 0003：建当月与下月两个分区；之后每月由定时任务提前建
   下月分区，建分区失败要告警，不静默跳过。
4. 回滚：每个迁移写 `downgrade`，只删本迁移建的对象；已入库的
   事件数据不随回滚删除。

## 4. 跨分区去重设计（M5）

为什么不能只靠 event_id 唯一索引：PostgreSQL 分区表上的唯一索引
必须包含全部的分区键。`event_id` 单列唯一索引在分区表上建不
出来；即使在每个分区上各建一个 `event_id` 唯一索引，去重也只在
分区内生效——同一 `event_id` 先落在 11 月分区、重放时落在 12 月
分区，两条都会入库，全局去重失效。主键 `(event_id, server_ts)`
同样只保证“同一分区键下唯一”，跨分区不去重。

交付采用全局去重表（不分区，单表承载全量 event_id）：

```sql
CREATE TABLE event_dedup (
    event_id     TEXT PRIMARY KEY,
    partition_name TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

写入流程（同一事务内完成，先去重后落库）：

```sql
BEGIN;
INSERT INTO event_dedup (event_id, partition_name)
VALUES (:event_id, :partition_name)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id;
-- 未返回行：说明 event_id 已存在，本条按 duplicate 丢弃，回滚后返回；
-- 返回行：再 INSERT INTO listening_events（路由到当月分区）。
COMMIT;
```

关键点：

- 去重判断只认 `event_dedup`，不认各分区的局部唯一索引；分区上
  的 `(event_id, server_ts)` 主键只是最后一道兜底，不作为去重依据。
- 同一事务内先插去重表、再插分区表；去重表插入冲突即整条丢弃，
  不会出现“去重表有、分区表无”的半写入。
- 并发重放靠 `event_dedup` 主键冲突兜底，不靠应用层先查后插
  （先查后插有竞态窗口）。
- `event_dedup` 只存 `event_id` 与首次入库分区，不存业务 payload，
  体量可控；保留期与业务数据一致，到期随分区归档一起清理。
- 样品对照：`EventStore` 的内存字典就是这张全局去重表的等价物——
  一个全局字典管全部 event_id，不分分区各管各的；测试
  `test_duplicate_across_partitions_still_one_row` 证明同一
  event_id 跨 11 月与 12 月分区仍只入库一条。

## 5. 异步队列设计

接口层只做三件事：批量上限校验、逐条校验、入队；不直接写库：

- 队列：Redis Streams（或等价任务队列），每条消息带 `event_id`
  做幂等键，worker 消费后按第 4 节流程落库。
- 至少一次投递：worker 崩溃或落库失败时消息不丢，超时未确认则
  重新投递；重复投递由 `event_dedup` 去重兜底，不会重复入库。
- 重试与死信：落库失败重试 3 次（指数退避），3 次仍失败进死信
  队列并告警，人工处理后可重放；死信重放同样走去重表，不重复入库。
- 计数口径（M11）：响应里的 stored / duplicates / rejected 以
  worker 实际落库结果为准，不是入队数。入队数只是“接口收到并
  放进 Redis Streams 的条数”；入队后 worker 校验丢弃的条计
  rejected、去重丢弃的条计 duplicates、落库失败进死信的条不计
  stored，只有真正写进分区表的条才计 stored。接口绝不能把入队
  数当 stored 返回——两者之差就是 rejected + duplicates +
  死信条数 + 仍在队列里未消费的条数。样品对照：`EventQueue`
  的 `enqueue` 只入队、`flush` 才落库并统计计数，测试
  `test_enqueue_count_differs_from_stored`（入队 3 条、落库 1 条）
  与 `test_submit_counts_are_actual_stored_not_enqueued` 证明
  样品响应计数同样以实际落库为准；生产接线时响应计数口径不变，
  仍按 worker 落库结果统计。队列深度是另外的监控指标（积压告
  警看它），不进响应计数。
- 批次回执与结果查询（M15）：异步接口不能同时承诺“立即返回”
  和“未知的最终落库计数”，两者只能二选一，机制如下：
  1. 立即返回只承诺已入队数：接口收批后只做批量上限校验、逐条
     校验与入队，立即返回 202 Accepted，响应只含 `batch_id`
     （服务端生成的批次号，随批入库、随回执返回）与 `enqueued`
     （已入队数），不含 stored / duplicates / rejected；worker
     还没落库，最终计数当时未知，不可在立即返回里承诺。
  2. 最终计数凭 batch_id 查回执：worker 落库完成后把最终计数
     写进批次回执（`batch_receipts` 表：batch_id 主键，status、
     enqueued、stored、duplicates、rejected、dead_letter、
     created_at、completed_at），客户端调结果查询接口
     `GET /api/mini/podcast/events/batches/{batch_id}` 拿回执；
     status 为 processing 时 stored / duplicates / rejected
     为 null，最终计数以 status 为 done 的回执为准；未知 batch_id
     返回 404；回执保留期与业务数据一致。
  3. worker 落库失败进死信的条计 dead_letter，不计 stored；死信
     重放后回执按重放结果更新，同一 batch_id 只出一份最终回执。
  样品对照：`EventQueue.submit_async` 返回 202 且不含三项计数，
  `get_batch_receipt` 查内存回执（落库前 processing、三项为
  None），`flush_batch` 模拟 worker 落库并把最终计数写进回执；
  同步 `submit` 是入队 + 当场 flush，响应与回执直接含最终计数。
  测试 `test_async_submit_returns_202_without_final_counts`、
  `test_async_receipt_reports_final_counts_after_worker_flush`、
  `test_async_receipt_unknown_batch_returns_none`、
  `test_sync_submit_issues_receipt_with_final_counts` 覆盖四种情形。
- 批次回执计数隔离（M18）：worker 落库必须按 batch_id 指定批次
  消费，不得一次扫全部待处理批次后把合计写进单个回执；多批次
  并存时各批计数互不混入，他批回执不因本批落库提前变 done。
  空批次也要写回执：无事件可落库时仍把回执置 done、计数 0/0/0，
  不得永久停留 processing。样品对照：`submit` 调
  `flush_batch(batch_id)` 不调全局 `flush()`，`_flush` 为指定
  批次预占 0/0/0 计数槽；测试
  `test_submit_does_not_mix_other_pending_batch_counts`、
  `test_empty_batch_receipt_becomes_done`、
  `test_empty_async_batch_receipt_becomes_done` 覆盖多批次隔离
  与空批次。50 条返回 200 只属同步样品路径，生产异步接口立即
  返回 202，最终计数凭 batch_id 查回执。
- P95 小于 100ms 的统计口径只统计接口返回耗时（含校验与入队，
  不含 worker 落库耗时）；部署后用真实压测核对，样品不伪造耗时数字。
- 样品对照：`EventQueue` 的 `_pending` 列表 + 同步 `flush` 只是
  “先收后写”流程的等价模拟，不是真实队列。

## 6. 样品与交付对照表

| 能力 | 样品（已实装） | 交付（待接真实实现） |
|---|---|---|
| event_id 去重 | 内存字典全局去重 | 全局去重表 `event_dedup` + 事务 |
| played_delta_sec 截断 | `truncate_delta`（35 秒） | 同样规则，落库前 worker 内执行 |
| 批量上限 50 / 51 返 422 | `EventQueue.submit` | 接口层同样校验 |
| client_ts 超 7 天丢弃 | `validate_event` | 接口层同样校验 |
| 按月分区 | 表名规则 + 月计数 | 真实 RANGE 分区表 + Alembic 迁移 |
| 异步队列写入 | 同步 flush 模拟 | Redis Streams + worker + 死信 |
| 响应计数口径 | flush 后按实际落库计（入队 3 条、落库 1 条） | worker 落库后按实际落库计，入队数不等于落库数 |
| 批次回执与结果查询 | submit_async 返回 202 只含 batch_id 与 enqueued；get_batch_receipt 查最终计数 | 立即返回 202 只含 batch_id 与 enqueued；最终计数凭 batch_id 查 batch_receipts 回执 |
| 批次回执计数隔离 | submit 只 flush 本批；空批次回执变 done、计数 0/0/0 | worker 按 batch_id 指定批次消费；空批次回执变 done |
| 埋点字典 | `docs/EVENT_DICTIONARY.md` | 同一份字典，随接口联调确认 |
