#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""变异自证：证明测试真能抓住回归，不是恒绿。

A 相：原样跑 pytest 全过。
B 相：依次注入 6 个变异（每次只改一处，跑完立即恢复并核对 SHA256）：
  M1 关掉 event_id 去重，预期 test_duplicate_event_id_stored_once 失败；
  M2 关掉 played_delta_sec 截断，预期 test_heartbeat_delta_120_truncated_to_35 失败；
  M3 批量上限从 50 放到 100，预期 test_batch_51_returns_422 失败
     （变异点在 src/events.py 的 MAX_BATCH 定义处，submit 与
     submit_async 两处判断共用该常量，一处改动同时覆盖两条路径）；
  M4 关掉专属字段校验，预期 test_validate_all_extra_fields_required 失败；
  M5 关掉布尔守卫，预期 test_bool_played_delta_rejected 失败。
  M6 关掉 event_type 字符串守卫，预期 test_event_type_non_string_rejected
     失败（列表/字典 event_type 抛 TypeError）。
任一相不符合预期即 exit 1；全部符合打印 MUTATION CHECK: PASS。
用法：python3 scripts/mutation_check.py [pytest解释器]
"""

from __future__ import annotations

import hashlib
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TARGET = ROOT / "src" / "events.py"
API_TARGET = ROOT / "src" / "api.py"

MUTANTS = [
    (
        "M1-disable-dedup",
        TARGET,
        '        if event_id in self._records:\n            return None, "duplicate"',
        '        if False:  # MUTATED: dedup disabled\n            return None, "duplicate"',
        ["tests/test_events.py::test_duplicate_event_id_stored_once"],
    ),
    (
        "M2-disable-truncation",
        TARGET,
        "    return min(played_delta_sec, MAX_DELTA_SEC)",
        "    return played_delta_sec  # MUTATED: truncation disabled",
        ["tests/test_events.py::test_heartbeat_delta_120_truncated_to_35"],
    ),
    (
        "M3-raise-batch-limit",
        TARGET,
        "MAX_BATCH = 50",
        "MAX_BATCH = 100  # MUTATED: batch limit raised",
        ["tests/test_events.py::test_batch_51_returns_422"],
    ),
    (
        "M4-disable-extra-validation",
        TARGET,
        '    ok, reason = _validate_extra_fields(event, event_type)',
        '    ok, reason = True, "ok"  # MUTATED: extra-field validation disabled',
        ["tests/test_events.py::test_validate_all_extra_fields_required"],
    ),
    (
        "M5-disable-bool-guard",
        TARGET,
        "    if isinstance(value, bool):",
        "    if False:  # MUTATED: bool guard disabled",
        ["tests/test_events.py::test_bool_played_delta_rejected"],
    ),
    (
        "M6-disable-event-type-str-guard",
        TARGET,
        "    if not isinstance(event_type, str) or event_type not in EVENT_TYPES:",
        "    if event_type not in EVENT_TYPES:  # MUTATED: event_type str guard disabled",
        ["tests/test_events.py::test_event_type_non_string_rejected"],
    ),
]


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(py: str, args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        [py, "-m", "pytest", "-q", *args],
        cwd=ROOT, capture_output=True, text=True, timeout=600,
    )


def main() -> int:
    py = sys.argv[1] if len(sys.argv) > 1 else sys.executable
    originals = {p: p.read_text(encoding="utf-8") for p in (TARGET, API_TARGET)}
    shas_before = {p: sha(p) for p in (TARGET, API_TARGET)}

    a = run(py, ["tests/"])
    last = a.stdout.strip().splitlines()[-1] if a.stdout.strip() else ""
    print("A-phase:", last)
    if a.returncode != 0:
        print("MUTATION CHECK: FAIL (A phase did not pass)")
        print(a.stdout[-2000:], a.stderr[-2000:])
        return 1

    caught = 0
    for name, target, anchor, mutated, tests in MUTANTS:
        assert anchor in originals[target], f"mutation anchor not found: {name}"
        target.write_text(originals[target].replace(anchor, mutated, 1),
                          encoding="utf-8")
        try:
            b = run(py, tests)
        finally:
            target.write_text(originals[target], encoding="utf-8")
        ok = b.returncode != 0 and sha(target) == shas_before[target]
        print(f"{name}: returncode={b.returncode} restored_sha_ok={sha(target) == shas_before[target]}")
        if not ok:
            print(f"MUTATION CHECK: FAIL ({name} not caught or file not restored)")
            print(b.stdout[-2000:], b.stderr[-2000:])
            return 1
        caught += 1

    c = run(py, ["tests/"])
    last = c.stdout.strip().splitlines()[-1] if c.stdout.strip() else ""
    print("C-phase:", last)
    if c.returncode != 0 or any(sha(p) != shas_before[p] for p in (TARGET, API_TARGET)):
        print("MUTATION CHECK: FAIL (C phase did not pass or file changed)")
        return 1

    print(f"MUTATION CHECK: PASS (mutants caught {caught}/6)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
