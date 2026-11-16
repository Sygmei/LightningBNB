package app

import (
	"context"
	"fmt"
	"log"
)

// sleepInhibitorAcquirer is replaceable in tests; production code uses the
// platform-specific acquireSleepInhibitor implementation.
var sleepInhibitorAcquirer = acquireSleepInhibitor

// holdSleepInhibitor prevents automatic (idle) system sleep until the returned
// release function is called. reason is shown by OS power tooling such as
// `pmset -g assertions` on macOS and `systemd-inhibit --list` on Linux.
func holdSleepInhibitor(ctx context.Context, reason string, logger *log.Logger) (func(), error) {
	inhibitor, err := sleepInhibitorAcquirer(ctx, reason)
	if err != nil {
		return nil, fmt.Errorf("prevent system sleep: %w", err)
	}
	logger.Printf("automatic system sleep prevention enabled")
	return func() {
		if err := inhibitor.Close(); err != nil {
			logger.Printf("release system sleep inhibitor: %v", err)
		}
	}, nil
}
