package main

import "testing"

func TestUsageErrorsExit2(t *testing.T) {
	t.Setenv("POLYTRANSIT_AMQP_URL", "")
	for name, args := range map[string][]string{
		"no url":          {"inspect", "q._error"},
		"no command":      {"--amqp-url", "amqp://x"},
		"unknown command": {"--amqp-url", "amqp://x", "delete", "q._error"},
		"no queue":        {"--amqp-url", "amqp://x", "inspect"},
	} {
		if got := run(args); got != 2 {
			t.Errorf("%s: exit %d, want 2", name, got)
		}
	}
	if got := run([]string{"--amqp-url", "amqp://x", "inspect", "regular.queue"}); got != 2 {
		t.Errorf("a non-failure queue: exit %d, want 2", got)
	}
	if got := run([]string{"inspect", "q._error", "--amqp-url", "amqp://x", "--limit", "5000"}); got != 2 {
		t.Errorf("a limit over the bound (flags after the queue): exit %d, want 2", got)
	}
}

func TestHelpExitsZero(t *testing.T) {
	if got := run([]string{"--help"}); got != 0 {
		t.Errorf("exit %d, want 0", got)
	}
}
