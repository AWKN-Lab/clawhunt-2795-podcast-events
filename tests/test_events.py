"""收听埋点事件规范与批量上报接口测试（ClawHunt #2795 / S6-POD-039 样品）。

AC 逐条映射：
- AC1 去重：test_duplicate_event_id_stored_once 等。
- AC2 截断：test_heartbeat_delta_120_truncated_to_35 等。
- AC3 批量上限：test_batch_51_returns_422 等。
- AC4 字典覆盖：test_dictionary_covers_all_12_events 等。

期望值用字面量写死，不是调被测函数算出来的；改坏被测逻辑时对应
用例必须变红（变异自证见 scripts/mutation_check.py）。
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.api import EventQueue, submit_events
from src.dictionary import EVENT_DICTIONARY
from src.events import (
    EVENT_TYPES,
    EventStore,
    is_complete,
    partition_table,
    truncate_delta,
    validate_event,
)

NOW = datetime(2026, 11, 27, 10, 0, 0, tzinfo=timezone.utc)
ROOT = Path(__file__).resolve().parent.parent


def _event(event_id="evt-0001", event_type="episode_view", **kw):
    base = {
        "event_id": event_id,
        "event_type": event_type,
        "user_id": "user-001",
        "session_id": "sess-001",
        "episode_id": "ep-1001",
        "client_ts": "2026-11-27T10:00:00Z",
        "page": "episode_detail",
        "source": "list",
    }
    base.update(kw)
    return base


# ---- AC1：同一 event_id 上报两次只入库一条 ----

def test_duplicate_event_id_stored_once():
    store = EventStore()
    stored1, s1 = store.insert(_event(), NOW)
    stored2, s2 = store.insert(_event(), NOW)
    assert s1 == "stored" and stored1 is not None
    assert s2 == "duplicate" and stored2 is None
    assert store.count() == 1


def test_different_event_ids_both_stored():
    store = EventStore()
    store.insert(_event("evt-0001"), NOW)
    store.insert(_event("evt-0002"), NOW)
    assert store.count() == 2


def test_duplicate_in_same_batch_counted():
    store = EventStore()
    status, body = submit_events([_event("evt-0001"), _event("evt-0001")], store, NOW)
    assert status == 200
    assert body["stored"] == 1
    assert body["duplicates"] == 1
    assert store.count() == 1


def test_duplicate_across_batches_still_one_row():
    store = EventStore()
    submit_events([_event("evt-0001")], store, NOW)
    status, body = submit_events([_event("evt-0001")], store, NOW)
    assert status == 200
    assert body["stored"] == 0
    assert body["duplicates"] == 1
    assert store.count() == 1


def test_duplicate_keeps_first_payload():
    store = EventStore()
    store.insert(_event("evt-0001", page="episode_detail"), NOW)
    store.insert(_event("evt-0001", page="share_page"), NOW)
    assert store.get("evt-0001")["page"] == "episode_detail"


# ---- AC2：played_delta_sec=120 的心跳入库后为 35 ----

def test_heartbeat_delta_120_truncated_to_35():
    store = EventStore()
    ev = _event("evt-0001", "heartbeat", position_sec=120, played_delta_sec=120)
    stored, _ = store.insert(ev, NOW)
    assert stored["played_delta_sec"] == 35


def test_truncate_delta_boundaries():
    assert truncate_delta(30) == 30
    assert truncate_delta(35) == 35
    assert truncate_delta(36) == 35
    assert truncate_delta(120) == 35
    assert truncate_delta(0) == 0


def test_heartbeat_delta_30_unchanged_via_api():
    store = EventStore()
    ev = _event("evt-0001", "heartbeat", position_sec=90, played_delta_sec=30)
    status, body = submit_events([ev], store, NOW)
    assert status == 200 and body["stored"] == 1
    assert store.get("evt-0001")["played_delta_sec"] == 30


def test_non_heartbeat_event_has_no_truncation():
    store = EventStore()
    ev = _event("evt-0001", "seek", from_sec=120, to_sec=300)
    stored, _ = store.insert(ev, NOW)
    assert stored["from_sec"] == 120 and stored["to_sec"] == 300


# ---- AC3：一批 51 条事件返回 422 ----

def test_batch_51_returns_422():
    events = [_event("evt-%04d" % i) for i in range(51)]
    status, body = submit_events(events)
    assert status == 422
    assert body["code"] == 422
    assert body["message"] == "BATCH_TOO_LARGE"


def test_batch_51_stores_nothing():
    store = EventStore()
    events = [_event("evt-%04d" % i) for i in range(51)]
    submit_events(events, store, NOW)
    assert store.count() == 0


def test_batch_50_returns_200():
    events = [_event("evt-%04d" % i) for i in range(50)]
    status, body = submit_events(events)
    assert status == 200
    assert body["stored"] == 50


def test_batch_1_returns_200():
    status, body = submit_events([_event()])
    assert status == 200
    assert body["stored"] == 1


def test_empty_batch_returns_200_zero_stored():
    status, body = submit_events([])
    assert status == 200
    assert body["stored"] == 0


# ---- AC4：埋点字典覆盖全部 12 种事件 ----

def test_dictionary_covers_all_12_events():
    assert len(EVENT_DICTIONARY) == 12
    assert set(EVENT_DICTIONARY) == set(EVENT_TYPES)


def test_dictionary_doc_covers_all_12_events():
    text = (ROOT / "docs" / "EVENT_DICTIONARY.md").read_text(encoding="utf-8")
    for name in EVENT_TYPES:
        assert ("## " + name) in text
    assert text.count("```json") == 12
    assert text.count("字段说明：") == 12
    assert text.count("示例 JSON：") == 12


def test_dictionary_each_event_has_fields_and_example():
    for name, entry in EVENT_DICTIONARY.items():
        assert entry["fields"], name
        assert entry["trigger"], name
        example = entry["example"]
        assert example["event_type"] == name
        assert json.dumps(example, ensure_ascii=False)
        assert example["event_id"] and example["episode_id"]


def test_dictionary_heartbeat_example_has_delta():
    example = EVENT_DICTIONARY["heartbeat"]["example"]
    assert example["position_sec"] == 90
    assert example["played_delta_sec"] == 30


# ---- 时效与校验边界 ----

def test_client_ts_skew_over_7_days_rejected():
    ev = _event(client_ts="2026-11-19T09:59:59Z")
    ok, reason = validate_event(ev, NOW)
    assert ok is False
    assert reason == "client_ts skew over 7 days"


def test_client_ts_skew_exactly_7_days_accepted():
    ev = _event(client_ts="2026-11-20T10:00:00Z")
    ok, _ = validate_event(ev, NOW)
    assert ok is True


def test_client_ts_future_skew_over_7_days_rejected():
    ev = _event(client_ts="2026-12-05T10:00:01Z")
    ok, _ = validate_event(ev, NOW)
    assert ok is False


def test_unknown_event_type_rejected():
    ok, reason = validate_event(_event(event_type="not_a_real_event"), NOW)
    assert ok is False and reason == "unknown event_type"


def test_missing_event_id_rejected():
    ev = _event()
    del ev["event_id"]
    ok, _ = validate_event(ev, NOW)
    assert ok is False


def test_anon_id_accepted_without_user_id():
    ev = _event()
    del ev["user_id"]
    ev["anon_id"] = "anon-xyz"
    ok, _ = validate_event(ev, NOW)
    assert ok is True


def test_neither_user_nor_anon_rejected():
    ev = _event()
    del ev["user_id"]
    ok, _ = validate_event(ev, NOW)
    assert ok is False


def test_invalid_source_rejected():
    ok, _ = validate_event(_event(source="wechat"), NOW)
    assert ok is False


def test_seek_missing_to_sec_rejected():
    ev = _event("evt-0001", "seek", from_sec=120)
    ok, reason = validate_event(ev, NOW)
    assert ok is False and reason == "to_sec invalid"


def test_rejected_event_does_not_block_batch():
    store = EventStore()
    good = _event("evt-0001")
    bad = _event("evt-0002", event_type="not_a_real_event")
    status, body = submit_events([good, bad], store, NOW)
    assert status == 200
    assert body["stored"] == 1 and body["rejected"] == 1
    assert store.count() == 1


# ---- 分区与完成判定 ----

def test_partition_table_monthly():
    assert partition_table(datetime(2026, 11, 27, tzinfo=timezone.utc)) == "listening_events_2026-11"
    assert partition_table(datetime(2026, 12, 1, tzinfo=timezone.utc)) == "listening_events_2026-12"


def test_partition_counts_by_month():
    store = EventStore()
    store.insert(_event("evt-0001"), datetime(2026, 11, 27, tzinfo=timezone.utc))
    store.insert(_event("evt-0002"), datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert store.partition_counts() == {
        "listening_events_2026-11": 1,
        "listening_events_2026-12": 1,
    }


def test_is_complete_at_90_percent():
    assert is_complete(540, 600) is True
    assert is_complete(539, 600) is False
    assert is_complete(600, 600) is True
    assert is_complete(10, 0) is False


# ---- M6 反例：事件校验覆盖全部专属字段 ----

def test_validate_all_extra_fields_required():
    """12 种事件逐种核对：缺任一专属字段判无效，字段齐全判有效。"""
    from src.events import _EXTRA_SPEC

    for event_type, spec in _EXTRA_SPEC.items():
        valid = dict(EVENT_DICTIONARY[event_type]["example"])
        ok, _ = validate_event(valid, NOW)
        assert ok is True, event_type
        for field, _kind in spec:
            broken = dict(valid)
            del broken[field]
            ok, reason = validate_event(broken, NOW)
            assert ok is False, (event_type, field)
            assert reason == "%s invalid" % field, (event_type, field)


def test_extra_field_wrong_type_rejected():
    """专属字段类型非法同样判无效：错类型、空字符串、非法取值。"""
    cases = [
        (_event("evt-0001", "chapter_click", chapter_id=123, position_sec=180), "chapter_id invalid"),
        (_event("evt-0001", "related_click", related_episode_id=""), "related_episode_id invalid"),
        (_event("evt-0001", "intro_request_click", target_episode_id=None), "target_episode_id invalid"),
        (_event("evt-0001", "outbound_click", target_url="ftp://example.invalid/x"), "target_url invalid"),
        (_event("evt-0001", "outbound_click", target_url=123), "target_url invalid"),
        (_event("evt-0001", "subscribe_click", channel=123), "channel invalid"),
        (_event("evt-0001", "complete", position_sec=540, duration_sec=0), "duration_sec invalid"),
        (_event("evt-0001", "seek", from_sec=120, to_sec="300"), "to_sec invalid"),
        (_event("evt-0001", "heartbeat", position_sec=90, played_delta_sec=-1), "played_delta_sec invalid"),
        (_event("evt-0001", "play_start", position_sec="90"), "position_sec invalid"),
    ]
    for ev, reason in cases:
        ok, got = validate_event(ev, NOW)
        assert ok is False and got == reason, (ev["event_type"], reason, got)


# ---- M6 反例：非字典输入不得中断整批 ----

def test_non_dict_input_rejected_by_validate():
    for bad in ("not-a-dict", None, 42, 3.5, ["evt-0001"], True):
        ok, reason = validate_event(bad, NOW)
        assert ok is False and reason == "event not a dict", bad


def test_non_dict_input_does_not_break_batch():
    store = EventStore()
    good = _event("evt-0001")
    status, body = submit_events(["not-a-dict", None, 42, good, {"bad": "shape"}], store, NOW)
    assert status == 200
    assert body["stored"] == 1
    assert body["rejected"] == 4
    assert store.count() == 1


def test_non_list_batch_returns_422():
    store = EventStore()
    status, body = submit_events(None, store, NOW)
    assert status == 422
    assert body["message"] == "BATCH_INVALID"
    assert store.count() == 0


# ---- M6 反例：布尔值与 NaN 不得通过心跳校验 ----

def test_bool_played_delta_rejected():
    # Python 里 True 是 int 的子类，isinstance(True, int) 为真，必须显式拦截。
    ev = _event("evt-0001", "heartbeat", position_sec=90, played_delta_sec=True)
    ok, reason = validate_event(ev, NOW)
    assert ok is False and reason == "played_delta_sec invalid"


def test_bool_position_sec_rejected():
    ev = _event("evt-0001", "play_start", position_sec=False)
    ok, reason = validate_event(ev, NOW)
    assert ok is False and reason == "position_sec invalid"


def test_nan_played_delta_rejected():
    # NaN 与任何数比较都为 False，旧的 `delta < 0` 判断会放行 NaN。
    import math

    ev = _event("evt-0001", "heartbeat", position_sec=90, played_delta_sec=math.nan)
    ok, reason = validate_event(ev, NOW)
    assert ok is False and reason == "played_delta_sec invalid"


def test_nan_and_inf_position_rejected():
    import math

    for bad in (math.nan, math.inf, -math.inf):
        ev = _event("evt-0001", "pause", position_sec=bad)
        ok, reason = validate_event(ev, NOW)
        assert ok is False and reason == "position_sec invalid", bad


# ---- M5：跨分区去重（样品内存字典全局去重；生产设计见文档） ----

def test_duplicate_across_partitions_still_one_row():
    """同一 event_id 先后落在 11 月与 12 月分区，仍只入库一条。"""
    store = EventStore()
    nov = datetime(2026, 11, 27, tzinfo=timezone.utc)
    dec = datetime(2026, 12, 1, tzinfo=timezone.utc)
    stored1, s1 = store.insert(_event("evt-0001"), nov)
    stored2, s2 = store.insert(_event("evt-0001"), dec)
    assert s1 == "stored" and stored1 is not None
    assert s2 == "duplicate" and stored2 is None
    assert store.count() == 1
    assert store.partition_counts() == {"listening_events_2026-11": 1}
    assert store.get("evt-0001")["_partition"] == "listening_events_2026-11"
