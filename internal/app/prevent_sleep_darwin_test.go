//go:build darwin

package app

import (
	"context"
	"os/exec"
	"strings"
	"testing"
)

func TestDarwinSleepInhibitorCreatesAndReleasesAssertion(t *testing.T) {
	const reason = "LightningBNB darwin inhibitor test"
	inhibitor, err := acquireSleepInhibitor(context.Background(), reason)
	if err != nil {
		t.Fatal(err)
	}
	if pmset, lookErr := exec.LookPath("pmset"); lookErr == nil {
		output, err := exec.Command(pmset, "-g", "assertions").CombinedOutput()
		if err == nil && !strings.Contains(string(output), reason) {
			t.Errorf("pmset assertions do not list %q:\n%s", reason, output)
		}
	}
	if err := inhibitor.Close(); err != nil {
		t.Fatal(err)
	}
	if err := inhibitor.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestDarwinSleepInhibitorHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := acquireSleepInhibitor(ctx, "canceled"); err == nil {
		t.Fatal("expected error for canceled context")
	}
}
