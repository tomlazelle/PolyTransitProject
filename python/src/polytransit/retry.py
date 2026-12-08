"""Retry schedule (docs/adr/001-delayed-retry-topology.md). Pure and identical across SDKs; see conformance/retry."""
from __future__ import annotations

import math
import random as _random
from typing import Callable


def _round_half_up(x: float) -> int:
    return math.floor(x + 0.5)


class RetrySchedule:
    """delay(n) = min(max, round(initial * factor^(n-1))) ms, n = failed attempt (1-based). Jitter is binary: delay or half."""

    def __init__(self, max_attempts: int, initial_delay: float, max_delay: float, backoff_factor: float, jitter: bool):
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if initial_delay < 0:
            raise ValueError("initial_delay must not be negative")
        if initial_delay > 0 and max_delay < initial_delay:
            raise ValueError("max_delay must be at least the initial delay")
        if backoff_factor < 1:
            raise ValueError("backoff_factor must be at least 1")
        self.max_attempts, self.initial_delay, self.max_delay = max_attempts, initial_delay, max_delay
        self.backoff_factor, self.jitter = backoff_factor, jitter

    @property
    def is_immediate(self) -> bool:
        return self.initial_delay == 0

    def base_delay_ms(self, failed_attempt: int) -> int:
        if self.is_immediate:
            return 0
        try:
            raw = self.initial_delay * 1000 * self.backoff_factor ** (failed_attempt - 1)
        except OverflowError:   # saturate: the cap applies anyway
            raw = math.inf
        return max(1, _round_half_up(min(raw, self.max_delay * 1000)))

    def delay_ms(self, failed_attempt: int, rng: Callable[[], float] | None = None) -> int:
        base = self.base_delay_ms(failed_attempt)
        if not self.jitter or self.is_immediate:
            return base
        return base if (rng or _random.random)() < 0.5 else max(1, base // 2)

    def tiers(self) -> list[int]:
        if self.is_immediate:
            return []
        out: set[int] = set()
        for attempt in range(1, self.max_attempts):
            d = self.base_delay_ms(attempt)
            out.add(d)
            if self.jitter:
                out.add(max(1, d // 2))
        return sorted(out)
