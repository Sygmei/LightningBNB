package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"strings"
	"testing"
)

type fakeInhibitor struct{ closed int }

func (f *fakeInhibitor) Close() error {
	f.closed++
	return nil
}

func TestHoldSleepInhibitorPassesReasonAndReleases(t *testing.T) {
	fake := &fakeInhibitor{}
	var gotReason string
	original := sleepInhibitorAcquirer
	sleepInhibitorAcquirer = func(_ context.Context, reason string) (io.Closer, error) {
		gotReason = reason
		return fake, nil
	}
	defer func() { sleepInhibitorAcquirer = original }()

	var logs bytes.Buffer
	release, err := holdSleepInhibitor(context.Background(), "test reason", log.New(&logs, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	if gotReason != "test reason" {
		t.Fatalf("reason = %q", gotReason)
	}
	if !strings.Contains(logs.String(), "sleep prevention enabled") {
		t.Fatalf("missing enable log: %q", logs.String())
	}
	release()
	if fake.closed != 1 {
		t.Fatalf("inhibitor closed %d times", fake.closed)
	}
}

func TestHoldSleepInhibitorWrapsAcquireError(t *testing.T) {
	original := sleepInhibitorAcquirer
	sentinel := errors.New("boom")
	sleepInhibitorAcquirer = func(context.Context, string) (io.Closer, error) { return nil, sentinel }
	defer func() { sleepInhibitorAcquirer = original }()

	_, err := holdSleepInhibitor(context.Background(), "x", log.New(io.Discard, "", 0))
	if !errors.Is(err, sentinel) || !strings.Contains(err.Error(), "prevent system sleep") {
		t.Fatalf("err = %v", err)
	}
}
