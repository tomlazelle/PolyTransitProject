import pytest

from polytransit.retry import RetrySchedule


@pytest.mark.parametrize("args", [(0, 1, 2, 2, False), (5, -1, 2, 2, False), (5, 2, 1, 2, False), (5, 1, 2, 0.5, False)])
def test_invalid_settings_rejected(args):
    with pytest.raises(ValueError):
        RetrySchedule(*args)


def test_immediate_has_no_tiers():
    s = RetrySchedule(5, 0, 0, 2, True)
    assert s.is_immediate and s.delay_ms(3) == 0 and s.tiers() == []


def test_huge_attempt_counts_saturate_at_the_cap():
    s = RetrySchedule(1100, 1.0, 60.0, 2.0, False)
    assert s.tiers()[-1] == 60000 and s.base_delay_ms(1099) == 60000
