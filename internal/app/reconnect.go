package app

import "time"

func busyRetryDelay(remaining time.Duration) time.Duration {
	// Poll long reservations moderately, but retry just after a near expiry.
	// Bound untrusted peer timing and retain support for legacy busy replies.
	if remaining <= 0 {
		return 5 * time.Second
	}
	return min(5*time.Second, max(time.Second, remaining+100*time.Millisecond))
}
