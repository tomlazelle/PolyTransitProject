package polytransit

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestAResourceMissingErrorIsNotSentAndMatchesItsSentinel(t *testing.T) {
	err := fmt.Errorf("publishing: %w", NewResourceMissingError("conf.a", "", errors.New("404")))
	if !errors.Is(err, ErrResourceMissing) {
		t.Error("does not match ErrResourceMissing")
	}
	if o, ok := ClassifyPublishOutcome(err); !ok || o != OutcomeNotSent {
		t.Errorf("classified as %q (ok %v)", o, ok)
	}
	var rm *ResourceMissingError
	if !errors.As(err, &rm) || rm.Resource != "conf.a" || !strings.Contains(rm.Error(), "conf.a") {
		t.Errorf("%+v", rm)
	}
}

func TestAdapterHelpersFollowTheProtocolSpelling(t *testing.T) {
	if HeaderMessageID != "x-message-id" || HeaderRetryCount != "x-retry-count" || HeaderInvalidConsumer != "x-invalid-consumer" || HeaderErrorConsumer != "x-error-consumer" {
		t.Error("an exported header name differs from the protocol's")
	}
	if RetryCount(map[string]string{HeaderRetryCount: "3"}) != 3 || RetryCount(map[string]string{HeaderRetryCount: "x"}) != 0 || RetryCount(nil) != 0 {
		t.Error("RetryCount")
	}
	if _, err := time.Parse(time.RFC3339Nano, UTCNow()); err != nil || !strings.HasSuffix(UTCNow(), "Z") {
		t.Errorf("UTCNow %q: %v", UTCNow(), err)
	}
	if VerifyExisting.String() != "verify-existing" || CreateIfMissing.String() != "create-if-missing" || ProvisioningMode(0) != VerifyExisting {
		t.Error("provisioning modes")
	}
}
