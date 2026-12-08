"""Runs conformance/retry against this SDK's RetrySchedule."""
import json

import pytest

from polytransit.retry import RetrySchedule
from conftest import CONFORMANCE

CASES = sorted((CONFORMANCE / "retry").glob("*.json"))


def test_suite_is_not_empty():
    assert len(CASES) >= 5


@pytest.mark.parametrize("path", CASES, ids=lambda p: p.stem)
def test_retry_case(path):
    c = json.loads(path.read_text())
    cfg = c["config"]
    s = RetrySchedule(cfg["maxAttempts"], cfg["initialDelaySeconds"], cfg["maxDelaySeconds"], cfg["backoffFactor"], cfg["jitter"])
    for step in c["plan"]:
        n = step["failedAttempt"]
        if step["action"] == "error-queue":
            assert n == cfg["maxAttempts"]
            continue
        assert s.base_delay_ms(n) == step["delayMs"]
        assert s.delay_ms(n, lambda: 0.1) == step["delayMs"]
        if "jitteredDelayMs" in step:
            assert s.delay_ms(n, lambda: 0.1) == step["jitteredDelayMs"]["random<0.5"]
            assert s.delay_ms(n, lambda: 0.9) == step["jitteredDelayMs"]["random>=0.5"]
    assert s.tiers() == c["tiersMs"]
