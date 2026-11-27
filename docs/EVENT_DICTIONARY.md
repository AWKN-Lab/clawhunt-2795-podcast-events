# 创始人播客收听埋点字典

覆盖全部 12 种事件。每种事件含触发时机、字段说明、示例 JSON。
公共字段：event_id（客户端生成的 UUID，用于去重）、user_id（登录用户）或
anon_id（访客在本地随机生成，不使用 openid）、session_id、episode_id、
client_ts、page、source（list / share / subscribe / related / external）。
上报接口 POST /api/mini/podcast/events，每批最多 50 条；服务端按 event_id
去重，丢弃 client_ts 与服务器时间相差超过 7 天的事件，played_delta_sec
截断到 35 秒，存入按月分区的 listening_events 表。样品只有内存字典与
同步 flush，没有真实分区表、迁移及异步队列；跨分区去重不能只靠 event_id
唯一索引，须走全局去重表，设计见 docs/PRODUCTION_DESIGN.md。

## episode_view

触发时机：打开单集详情页。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "episode_view",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "position_sec": 0
}
```

## play_start

触发时机：点击播放，音频开始播放。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- position_sec（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "play_start",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "position_sec": 0
}
```

## heartbeat

触发时机：播放中每 30 秒一次。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- position_sec（专属字段）
- played_delta_sec（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "heartbeat",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "position_sec": 90,
  "played_delta_sec": 30
}
```

## pause

触发时机：暂停播放。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- position_sec（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "pause",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "position_sec": 120
}
```

## seek

触发时机：拖动进度条。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- from_sec（专属字段）
- to_sec（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "seek",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "from_sec": 120,
  "to_sec": 300
}
```

## complete

触发时机：播放进度达到单集时长 90%。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- position_sec（专属字段）
- duration_sec（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "complete",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "position_sec": 540,
  "duration_sec": 600
}
```

## chapter_click

触发时机：点击章节跳转。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- chapter_id（专属字段）
- position_sec（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "chapter_click",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "chapter_id": "ch-02",
  "position_sec": 180
}
```

## related_exposure

触发时机：相关推荐卡片曝光。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- related_episode_id（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "related_exposure",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "related_episode_id": "ep-1002"
}
```

## related_click

触发时机：点击相关推荐卡片。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- related_episode_id（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "related_click",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "related_episode_id": "ep-1002"
}
```

## intro_request_click

触发时机：点击索要介绍入口。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- target_episode_id（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "intro_request_click",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "target_episode_id": "ep-1003"
}
```

## outbound_click

触发时机：点击外链跳转。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- target_url（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "outbound_click",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "target_url": "https://example.invalid/intro"
}
```

## subscribe_click

触发时机：点击订阅按钮。

字段说明：

- event_id（公共字段）
- user_id（公共字段）
- anon_id（公共字段）
- session_id（公共字段）
- episode_id（公共字段）
- client_ts（公共字段）
- page（公共字段）
- source（公共字段）
- channel（专属字段）

示例 JSON：

```json
{
  "event_id": "evt-0001",
  "event_type": "subscribe_click",
  "user_id": "user-001",
  "session_id": "sess-001",
  "episode_id": "ep-1001",
  "client_ts": "2026-11-27T10:00:00Z",
  "page": "episode_detail",
  "source": "list",
  "channel": "detail_page"
}
```
