package app

import (
	"testing"
	"time"
)

func TestBusyRetryDelay(t *testing.T) {
	for _, tc := range []struct{ remaining, want time.Duration }{
		{0, 5 * time.Second},
		{60 * time.Second, 5 * time.Second},
		{2 * time.Second, 2100 * time.Millisecond},
		{time.Millisecond, time.Second},
	} {
		if got := busyRetryDelay(tc.remaining); got != tc.want {
			t.Errorf("remaining=%s retry=%s want=%s", tc.remaining, got, tc.want)
		}
	}
}
