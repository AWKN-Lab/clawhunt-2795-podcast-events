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


# ---- M11 反例：event_type 非字符串不得抛异常 ----

def test_event_type_non_string_rejected():
    """event_type 为列表/字典时 `in EVENT_TYPES` 会抛 TypeError
    （不可哈希值）；必须先判字符串类型，判无效且不抛异常。"""
    for bad in (["heartbeat"], {"type": "heartbeat"}, 123, 3.5, True, None):
        ev = _event("evt-0001", "heartbeat", position_sec=90, played_delta_sec=30)
        ev["event_type"] = bad
        ok, reason = validate_event(ev, NOW)
        assert ok is False and reason == "unknown event_type", bad


def test_event_type_non_string_does_not_break_batch():
    store = EventStore()
    good = _event("evt-0001")
    bad_list = _event("evt-0002")
    bad_list["event_type"] = ["episode_view"]
    bad_dict = _event("evt-0003")
    bad_dict["event_type"] = {"type": "episode_view"}
    bad_num = _event("evt-0004")
    bad_num["event_type"] = 123
    status, body = submit_events([bad_list, good, bad_dict, bad_num], store, NOW)
    assert status == 200
    assert body["stored"] == 1 and body["rejected"] == 3
    assert store.count() == 1


# ---- M11 反例：公共字段缺失或类型非法判无效 ----

def test_common_fields_missing_rejected():
    """公共字段逐个缺失都判无效；user_id 与 anon_id 都缺才判无效。"""
    cases = [
        ("event_id", "event_id missing"),
        ("session_id", "session_id/episode_id missing"),
        ("episode_id", "session_id/episode_id missing"),
        ("client_ts", "client_ts invalid"),
        ("page", "page invalid"),
        ("source", "source invalid"),
    ]
    for field, reason in cases:
        ev = _event()
        del ev[field]
        ok, got = validate_event(ev, NOW)
        assert ok is False and got == reason, (field, got)
    ev = _event()
    del ev["user_id"]
    ok, got = validate_event(ev, NOW)
    assert ok is False and got == "user_id/anon_id missing"


def test_common_fields_wrong_type_rejected():
    """公共字段类型非法判无效：数字、列表、字典、空字符串都不算有效值。"""
    cases = [
        ("event_id", 123, "event_id missing"),
        ("event_id", ["evt-0001"], "event_id missing"),
        ("event_id", "   ", "event_id missing"),
        ("session_id", 123, "session_id/episode_id missing"),
        ("session_id", ["sess-001"], "session_id/episode_id missing"),
        ("episode_id", {"id": "ep-1001"}, "session_id/episode_id missing"),
        ("client_ts", 20261127, "client_ts invalid"),
        ("client_ts", ["2026-11-27T10:00:00Z"], "client_ts invalid"),
        ("page", 123, "page invalid"),
        ("page", "", "page invalid"),
        ("source", 123, "source invalid"),
        ("source", ["list"], "source invalid"),
        ("user_id", 123, "user_id/anon_id missing"),
    ]
    for field, bad, reason in cases:
        ev = _event()
        ev[field] = bad
        ok, got = validate_event(ev, NOW)
        assert ok is False and got == reason, (field, bad, got)


# ---- M11 反例：played_delta_sec 非法类型判无效 ----

def test_played_delta_sec_illegal_types_rejected():
    """played_delta_sec 为字符串、布尔值、NaN/inf、None、列表、
    字典时判无效；布尔值与 NaN 须经 _is_finite_number 拦截，
    字符串须经类型检查拦截，不得走到截断逻辑。"""
    import math

    for bad in ("30", True, False, math.nan, math.inf, -math.inf, None, [30], {"sec": 30}):
        ev = _event("evt-0001", "heartbeat", position_sec=90, played_delta_sec=bad)
        ok, reason = validate_event(ev, NOW)
        assert ok is False and reason == "played_delta_sec invalid", bad


# ---- M11：异步入队数不等于实际落库数 ----

def test_enqueue_count_differs_from_stored():
    """入队 3 条（1 条正常、1 条重复、1 条非法），实际落库只有 1 条：
    入队数 3 不等于 stored 1；flush 后待落库队列清空。"""
    store = EventStore()
    queue = EventQueue(store)
    good = _event("evt-0001")
    dup = _event("evt-0001")
    bad = _event("evt-0002", event_type="not_a_real_event")
    enqueued = queue.enqueue([good, dup, bad])
    assert enqueued == 3
    assert queue.pending_count() == 3
    assert store.count() == 0
    status, body = queue.flush(NOW)
    assert status == 200
    assert body["stored"] == 1 and body["duplicates"] == 1 and body["rejected"] == 1
    assert queue.pending_count() == 0
    assert store.count() == 1


def test_submit_counts_are_actual_stored_not_enqueued():
    """submit 的响应计数以实际落库为准：上报 3 条，stored 是 1
    不是入队数 3；duplicates 与 rejected 各 1，库内计数为 1。"""
    store = EventStore()
    good = _event("evt-0001")
    dup = _event("evt-0001")
    bad = _event("evt-0002", event_type="not_a_real_event")
    status, body = submit_events([good, dup, bad], store, NOW)
    assert status == 200
    assert body["stored"] == 1
    assert body["duplicates"] == 1 and body["rejected"] == 1
    assert store.count() == 1


# ---- M15：批次回执与结果查询（异步接口最终落库计数） ----

def test_async_submit_returns_202_without_final_counts():
    """异步接口立即返回 202，只含 batch_id 与已入队数，不含
    stored / duplicates / rejected——最终计数当时未知，不可承诺。"""
    store = EventStore()
    queue = EventQueue(store)
    events = [_event("evt-0001"), _event("evt-0002"), _event("evt-0003")]
    status, body = queue.submit_async(events, NOW)
    assert status == 202
    assert body["code"] == 202 and body["message"] == "accepted"
    assert body["batch_id"].startswith("batch-")
    assert body["enqueued"] == 3
    assert "stored" not in body and "duplicates" not in body and "rejected" not in body
    assert queue.pending_count() == 3
    assert store.count() == 0


def test_async_receipt_reports_final_counts_after_worker_flush():
    """入队后查回执为 processing、三项计数为 None；worker 落库
    （flush_batch）后回执为 done，三项计数为最终值。"""
    store = EventStore()
    queue = EventQueue(store)
    good = _event("evt-0001")
    dup = _event("evt-0001")
    bad = _event("evt-0002", event_type="not_a_real_event")
    status, body = queue.submit_async([good, dup, bad], NOW)
    assert status == 202
    batch_id = body["batch_id"]
    receipt = queue.get_batch_receipt(batch_id)
    assert receipt["status"] == "processing"
    assert receipt["enqueued"] == 3
    assert receipt["stored"] is None
    assert receipt["duplicates"] is None and receipt["rejected"] is None
    status, done = queue.flush_batch(batch_id, NOW)
    assert status == 200
    assert done["status"] == "done"
    assert done["stored"] == 1 and done["duplicates"] == 1 and done["rejected"] == 1
    assert done["dead_letter"] == 0
    assert queue.get_batch_receipt(batch_id) == done
    assert queue.pending_count() == 0
    assert store.count() == 1


def test_async_receipt_unknown_batch_returns_none():
    """未知 batch_id 查回执返回 None（生产接口对应 404）；worker
    落库未知批次返回 404 BATCH_NOT_FOUND。"""
    store = EventStore()
    queue = EventQueue(store)
    assert queue.get_batch_receipt("batch-does-not-exist") is None
    status, body = queue.flush_batch("batch-does-not-exist", NOW)
    assert status == 404 and body["message"] == "BATCH_NOT_FOUND"


def test_sync_submit_issues_receipt_with_final_counts():
    """同步 submit 是入队 + 当场 flush，响应直接含最终计数，同时
    签发 batch_id，凭它查到的回执与响应计数一致。"""
    store = EventStore()
    queue = EventQueue(store)
    good = _event("evt-0001")
    dup = _event("evt-0001")
    bad = _event("evt-0002", event_type="not_a_real_event")
    status, body = queue.submit([good, dup, bad], NOW)
    assert status == 200
    assert body["stored"] == 1 and body["duplicates"] == 1 and body["rejected"] == 1
    assert body["batch_id"].startswith("batch-")
    receipt = queue.get_batch_receipt(body["batch_id"])
    assert receipt["status"] == "done"
    assert receipt["stored"] == 1 and receipt["duplicates"] == 1 and receipt["rejected"] == 1


# ---- M18：批次回执计数隔离（指定批次 flush 与空批次） ----

def test_submit_does_not_mix_other_pending_batch_counts():
    """多批次隔离反例：A 批先入队未落库，B 批 submit 只计本批，
    不混入 A 批；A 批回执仍 processing、待落库仍在，flush_batch
    后 A 批才变 done 且计数只属 A 批。"""
    store = EventStore()
    queue = EventQueue(store)
    status, body_a = queue.submit_async([_event("evt-A1"), _event("evt-A2")], NOW)
    assert status == 202
    batch_a = body_a["batch_id"]
    status, body_b = queue.submit([_event("evt-B1")], NOW)
    assert status == 200
    assert body_b["stored"] == 1 and body_b["duplicates"] == 0 and body_b["rejected"] == 0
    assert store.count() == 1
    assert queue.pending_count() == 2
    receipt_a = queue.get_batch_receipt(batch_a)
    assert receipt_a["status"] == "processing"
    assert receipt_a["stored"] is None
    receipt_b = queue.get_batch_receipt(body_b["batch_id"])
    assert receipt_b["status"] == "done" and receipt_b["stored"] == 1
    status, done_a = queue.flush_batch(batch_a, NOW)
    assert status == 200
    assert done_a["status"] == "done" and done_a["stored"] == 2
    assert queue.pending_count() == 0
    assert store.count() == 3


def test_empty_batch_receipt_becomes_done():
    """空批次反例：同步 submit([]) 返回 200、计数 0/0/0，回执
    正常变 done，不永久停留 processing。"""
    store = EventStore()
    queue = EventQueue(store)
    status, body = queue.submit([], NOW)
    assert status == 200
    assert body["stored"] == 0 and body["duplicates"] == 0 and body["rejected"] == 0
    receipt = queue.get_batch_receipt(body["batch_id"])
    assert receipt["status"] == "done"
    assert receipt["enqueued"] == 0
    assert receipt["stored"] == 0 and receipt["duplicates"] == 0 and receipt["rejected"] == 0
    assert store.count() == 0


def test_empty_async_batch_receipt_becomes_done():
    """空批次反例（异步）：submit_async([]) 入队 0 条，回执先为
    processing；flush_batch 后回执变 done，计数 0/0/0。"""
    store = EventStore()
    queue = EventQueue(store)
    status, body = queue.submit_async([], NOW)
    assert status == 202 and body["enqueued"] == 0
    batch_id = body["batch_id"]
    assert queue.get_batch_receipt(batch_id)["status"] == "processing"
    status, done = queue.flush_batch(batch_id, NOW)
    assert status == 200
    assert done["status"] == "done"
    assert done["stored"] == 0 and done["duplicates"] == 0 and done["rejected"] == 0
    assert queue.get_batch_receipt(batch_id) == done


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
