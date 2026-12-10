package polytransit

import (
	"errors"
	"math"
	"sort"
	"time"
)

// RetryConfig is the delay before each retry (ADR 001): initial * factor^(n-1), capped, with binary jitter. A zero InitialDelay
// redelivers immediately. A nil *RetryConfig in Config means the defaults (1s, x2, 60s cap, jitter).
type RetryConfig struct {
	InitialDelay  time.Duration
	MaxDelay      time.Duration
	BackoffFactor float64
	NoJitter      bool
}

// DefaultRetry returns the library defaults.
func DefaultRetry() RetryConfig {
	return RetryConfig{InitialDelay: time.Second, MaxDelay: 60 * time.Second, BackoffFactor: 2}
}

// RetrySchedule is pure and identical across SDKs; see conformance/retry.
type RetrySchedule struct {
	MaxAttempts   int
	InitialDelay  float64 // seconds
	MaxDelay      float64 // seconds
	BackoffFactor float64
	Jitter        bool
}

func NewRetrySchedule(maxAttempts int, initialDelay, maxDelay, backoffFactor float64, jitter bool) (*RetrySchedule, error) {
	switch {
	case maxAttempts < 1:
		return nil, errors.New("max attempts must be at least 1")
	case initialDelay < 0:
		return nil, errors.New("initial delay must not be negative")
	case initialDelay > 0 && maxDelay < initialDelay:
		return nil, errors.New("max delay must be at least the initial delay")
	case backoffFactor < 1:
		return nil, errors.New("backoff factor must be at least 1")
	}
	return &RetrySchedule{maxAttempts, initialDelay, maxDelay, backoffFactor, jitter}, nil
}

func (s *RetrySchedule) IsImmediate() bool { return s.InitialDelay == 0 }

// BaseDelayMs is the delay after failedAttempt (1-based) before jitter.
func (s *RetrySchedule) BaseDelayMs(failedAttempt int) int {
	if s.IsImmediate() {
		return 0
	}
	raw := s.InitialDelay * 1000 * math.Pow(s.BackoffFactor, float64(failedAttempt-1))
	capped := math.Min(raw, s.MaxDelay*1000) // +Inf saturates here
	ms := int(math.Floor(capped + 0.5))
	if ms < 1 {
		ms = 1
	}
	return ms
}

// DelayMs applies binary jitter: the delay, or half of it. random is in [0, 1).
func (s *RetrySchedule) DelayMs(failedAttempt int, random float64) int {
	base := s.BaseDelayMs(failedAttempt)
	if !s.Jitter || s.IsImmediate() || random < 0.5 {
		return base
	}
	if half := base / 2; half > 1 {
		return half
	}
	return 1
}

// Tiers are the wait queues a consumer must declare at start, ascending.
func (s *RetrySchedule) Tiers() []int {
	if s.IsImmediate() {
		return nil
	}
	seen := map[int]bool{}
	for attempt := 1; attempt < s.MaxAttempts; attempt++ {
		d := s.BaseDelayMs(attempt)
		seen[d] = true
		if s.Jitter {
			h := d / 2
			if h < 1 {
				h = 1
			}
			seen[h] = true
		}
	}
	out := make([]int, 0, len(seen))
	for d := range seen {
		out = append(out, d)
	}
	sort.Ints(out)
	return out
}
