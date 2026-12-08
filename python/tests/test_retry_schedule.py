import pytest

from polytransit.retry import RetrySchedule


@pytest.mark.parametrize("args", [(0, 1, 2, 2, False), (5, -1, 2, 2, False), (5, 2, 1, 2, False), (5, 1, 2, 0.5, False)])
def test_invalid_settings_rejected(args):
    with pytest.raises(ValueError):
        RetrySchedule(*args)


def test_immediate_has_no_tiers():
    s = RetrySchedule(5, 0, 0, 2, True)
    assert s.is_immediate and s.delay_ms(3) == 0 and s.tiers() == []
