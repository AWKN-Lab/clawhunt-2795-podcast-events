# clawhunt-2795-podcast-events

ClawHunt #2795 样品仓（任务编码 S6-POD-039）：会员空间平台 · 创始人播客
收听埋点事件规范与批量上报接口。

实现 `POST /api/mini/podcast/events` 的批量上报逻辑：每批最多 50 条，
服务端按 `event_id` 去重，丢弃 `client_ts` 与服务器时间相差超过 7 天的
事件，`played_delta_sec` 截断到 35 秒，存入按月分区的 `listening_events`
表；写入走异步队列，接口 P95 小于 100ms（生产部署指标）。
诚实说明：样品只有内存字典与同步 flush，没有真实分区表、迁移及
异步队列，三者是交付时要接的真实实现，设计见
`docs/PRODUCTION_DESIGN.md`。
另交 Markdown 埋点字典 `docs/EVENT_DICTIONARY.md`，覆盖全部 12 种事件，
每种都有触发时机、字段说明与示例 JSON，供小程序各组件对照实现。

只用虚构测试数据，不含任何真实个人信息、企业信息与客户名称。

## 接口与响应

```http
POST /api/mini/podcast/events
Content-Type: application/json

[{"event_id": "evt-0001", "event_type": "heartbeat", "user_id": "user-001",
  "session_id": "sess-001", "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z", "page": "episode_detail",
  "source": "list", "position_sec": 90, "played_delta_sec": 120}]
```

正常返回 200（同步样品路径；生产异步接口立即返回 202）：

```json
{"code": 0, "message": "ok", "stored": 1, "duplicates": 0, "rejected": 0}
```

一批 51 条返回 422，整批不入库：

```json
{"code": 422, "message": "BATCH_TOO_LARGE",
 "detail": "batch size 51 exceeds max 50",
 "stored": 0, "duplicates": 0, "rejected": 0}
```

## 计数口径：入队数不等于落库数

响应里的 `stored` / `duplicates` / `rejected` 以实际落库为准，
不是入队数。样品的 `submit` 是“入队 + 指定批次 flush”：先
`enqueue` 再立即 `flush_batch(batch_id)`，响应计数只按本批
flush 实际落库结果统计，所以 `stored` 等于实际入库条数；但入队数只是“收到并放进队列的
条数”——入队后校验丢弃的条计 `rejected`、去重丢弃的条计
`duplicates`，都不计 `stored`（测试
`test_enqueue_count_differs_from_stored`：入队 3 条，实际落库
只有 1 条）。生产上接口只做校验与入队、worker 落库，响应计数
口径不变，仍按 worker 实际落库结果统计，绝不能把入队数当
`stored` 报；worker 落库失败进死信的条同样不计 `stored`；队列
深度是另外的监控指标，不进响应计数。交付接线见
`docs/PRODUCTION_DESIGN.md` 第 5 节。

## 批次回执与结果查询：最终落库计数怎么拿（M15）

异步接口不能同时承诺“立即返回”和“未知的最终落库计数”：

- 立即返回：`POST /api/mini/podcast/events` 只做批量上限校验、
  逐条校验与入队，立即返回 202 Accepted，响应只含 `batch_id`
  与 `enqueued`（已入队数），不含 `stored` / `duplicates` /
  `rejected`——worker 还没落库，最终计数当时未知，不可承诺。
- 结果查询：worker 落库完成后把最终计数写进批次回执，客户端
  凭 `batch_id` 调 `GET /api/mini/podcast/events/batches/{batch_id}`
  查回执，`status` 为 `done` 时 `stored` / `duplicates` /
  `rejected`（与 `dead_letter` 死信条数）即最终计数；`status`
  为 `processing` 时三项计数为 null，最终计数以落库完成后的
  回执为准；未知 `batch_id` 返回 404。
- 样品对照：`EventQueue.submit_async` 返回 202 且不含三项计数，
  `get_batch_receipt` 查回执（落库前 processing、三项为 None），
  `flush_batch` 模拟 worker 落库并把最终计数写进回执；同步
  `submit` 是入队 + 当场指定批次 flush，响应与回执直接含最终计数。
  测试 `test_async_submit_returns_202_without_final_counts`、
  `test_async_receipt_reports_final_counts_after_worker_flush`、
  `test_async_receipt_unknown_batch_returns_none`、
  `test_sync_submit_issues_receipt_with_final_counts` 覆盖四种情形。
  生产接线见 `docs/PRODUCTION_DESIGN.md` 第 5 节。

## 批次回执计数隔离（M18）

- `submit` 只 flush 本批次（`flush_batch(batch_id)`），不调全局
  `flush()`：他批待落库事件不混入本批计数、不提前变 done。
  测试 `test_submit_does_not_mix_other_pending_batch_counts`：
  A 批 2 条先入队未落库，B 批 submit 只计本批 1 条，A 批回执
  仍 processing、待落库仍 2 条，`flush_batch(A)` 后 A 批才变
  done 且只计 2 条。
- 空批次也进计数循环：`submit([])` 与 `submit_async([])` 后
  `flush_batch` 都把回执写成 done、计数 0/0/0，不永久停留
  processing。测试 `test_empty_batch_receipt_becomes_done`、
  `test_empty_async_batch_receipt_becomes_done` 覆盖同步与异步。
- 50 条返回 200 只属同步样品路径；生产异步接口立即返回 202，
  最终计数凭 `batch_id` 查回执。

## 12 种事件

| 事件 | 触发时机 |
|---|---|
| episode_view | 打开单集详情页时触发一次 |
| play_start | 点击播放、音频开始播放时触发一次 |
| heartbeat | 播放中每 30 秒一次，带 position_sec 与 played_delta_sec |
| pause | 暂停播放时触发一次 |
| seek | 拖动进度条时触发一次，带 from_sec 与 to_sec |
| complete | 播放进度达到单集时长 90% 时触发一次 |
| chapter_click | 点击章节跳转时触发一次 |
| related_exposure | 相关推荐卡片曝光时触发一次 |
| related_click | 点击相关推荐卡片时触发一次 |
| intro_request_click | 点击索要介绍入口时触发一次 |
| outbound_click | 点击外链跳转时触发一次 |
| subscribe_click | 点击订阅按钮时触发一次 |

公共字段：event_id（客户端生成的 UUID，用于去重）、user_id（登录用户）
或 anon_id（访客在本地随机生成，不使用 openid）、session_id、episode_id、
client_ts、page、source（list / share / subscribe / related / external）。

## 清洗与分区规则

- 同一 event_id 上报两次只入库一条，第二条计入 duplicates。
- heartbeat 的 played_delta_sec 超过 35 秒时截断到 35 秒。
- client_ts 与服务器时间相差超过 7 天的事件丢弃，计入 rejected。
- 校验失败的单条事件丢弃，不阻塞同批其他事件。
- 存储表按月分区，表名 `listening_events_YYYY-MM`。
- complete 判定：播放进度达到单集时长 90%。

## 一键复跑

```bash
bash setup.sh
```

输出 `SELFTEST: PASS` 即通过：1/3 pytest、2/3 变异自证、3/3 MANIFEST 核验。

## 生产接线

- 本样品是纯标准库内存等价实现，未接真实 FastAPI、PostgreSQL、Redis；
  只有内存字典与同步 flush，没有真实分区表、迁移及异步队列。
- 生产接线（设计见 `docs/PRODUCTION_DESIGN.md`）：FastAPI 路由
  `POST /api/mini/podcast/events` 调 `EventQueue.submit`；接口只做
  校验与入队，worker 按“全局去重表先插、再插当月分区”的同一事务
  落库。注意：分区表上 event_id 单列唯一索引建不出来、也做不了
  全局去重，跨分区去重必须走不分区的全局去重表 `event_dedup`
 （`event_id` 主键，`ON CONFLICT DO NOTHING`），分区上的复合主键
  只是最后一道兜底，不作为去重依据。
- P95 小于 100ms 靠异步队列写入保证，部署后用真实压测核对，不在本样品伪造耗时数字。

## 证据

- `evidence/pytest-20261128-round4.log`：pytest 原始日志（第四轮返工后 55 passed）。
- `evidence/mutation-check-20261128-round4.log`：变异自证原始日志（第四轮返工后 6/6）。
- 旧日志 `evidence/pytest-20261128-round3.log` 与
  `evidence/mutation-check-20261128-round3.log` 保留，供对照第三轮返工后 52 passed / 6/6；`evidence/pytest-20261128-round2.log` 与
  `evidence/mutation-check-20261128-round2.log` 保留，供对照第二轮返工后 48 passed / 6/6；`evidence/pytest-20261128.log` 与
  `evidence/mutation-check-20261128.log` 保留，供对照第一轮返工后 41 passed / 5/5；`evidence/pytest-20261127.log` 与
  `evidence/mutation-check-20261127.log` 保留，供对照返工前 31 passed / 3/3。
- MANIFEST 不含自测输出日志 `evidence/selftest-setup-sh-20261128-round4.log`：
  该文件是自测的输出文件，写入即改变自身哈希，无法列入清单自证。
