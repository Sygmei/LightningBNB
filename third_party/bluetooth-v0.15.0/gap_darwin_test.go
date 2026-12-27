package bluetooth

import (
	"testing"
	"time"

	"github.com/tinygo-org/cbgo"
)

func TestClearConnectAttemptDoesNotDeleteNewerAttempt(t *testing.T) {
	adapter := &Adapter{}
	first := make(chan cbgo.Peripheral, 1)
	second := make(chan cbgo.Peripheral, 1)
	const id = "test-peripheral"

	adapter.connectMap.Store(id, first)
	adapter.connectMap.Store(id, second)
	clearConnectAttempt(adapter, id, first)

	got, ok := adapter.connectMap.Load(id)
	if !ok || got != second {
		t.Fatalf("newer connection attempt was removed: %v, %t", got, ok)
	}
	clearConnectAttempt(adapter, id, second)
	if _, ok := adapter.connectMap.Load(id); ok {
		t.Fatal("owned connection attempt was not removed")
	}
}

func TestConnectWaitsForEarlierDisconnectEvent(t *testing.T) {
	adapter := &Adapter{}
	const id = "test-peripheral"

	// Nothing pending: no delay.
	started := time.Now()
	adapter.waitForDisconnect(id, time.Minute)

	adapter.expectDisconnect(id)
	adapter.expectDisconnect(id) // a repeated Disconnect shares the same event
	waiting := make(chan struct{})
	go func() {
		adapter.waitForDisconnect(id, time.Minute)
		close(waiting)
	}()
	select {
	case <-waiting:
		t.Fatal("connection did not wait for the pending disconnect")
	case <-time.After(20 * time.Millisecond):
	}
	adapter.finishDisconnect(id)
	<-waiting

	// A missing event delays only one attempt, and only up to the timeout.
	adapter.expectDisconnect(id)
	adapter.waitForDisconnect(id, 10*time.Millisecond)
	adapter.waitForDisconnect(id, time.Minute)
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("waits took %s", elapsed)
	}
}
