package ble

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"tinygo.org/x/bluetooth"
)

func TestApplicationConnectDeadlinesOutliveDarwinBackendCleanup(t *testing.T) {
	// tinygo.org/x/bluetooth uses a ten-second Connect timeout and this
	// repository's Darwin patch allows two more seconds for an earlier
	// disconnect to finish and two for asynchronous cancellation. Application
	// deadlines must not abandon that call first.
	const backendWorstCase = 14 * time.Second
	if identityProbeTimeout <= backendWorstCase {
		t.Fatalf("identity probe timeout %s does not outlive backend cleanup", identityProbeTimeout)
	}
	if connectAttemptTimeout <= backendWorstCase {
		t.Fatalf("connect attempt timeout %s does not outlive backend cleanup", connectAttemptTimeout)
	}
}

func TestPendingConnectionCanOnlyBeTakenOnce(t *testing.T) {
	native := bluetooth.Device{}
	pending := newPendingConnection(&native)
	if _, ok := pending.take(); !ok {
		t.Fatal("first take did not return the pending connection")
	}
	if _, ok := pending.take(); ok {
		t.Fatal("pending connection was returned more than once")
	}
}

func TestValidateConnectedDeviceRejectsEmptyBackendResult(t *testing.T) {
	var address bluetooth.Address
	if runtime.GOOS == "darwin" {
		address.Set("8ae2e0e5-a073-5403-6327-327ff30c885b")
	} else {
		address.Set("01:02:03:04:05:06")
	}
	if err := validateConnectedDevice(bluetooth.Device{}, address); err == nil {
		t.Fatal("empty backend device was accepted")
	}
	if err := validateConnectedDevice(bluetooth.Device{Address: address}, address); err != nil {
		t.Fatalf("connected device was rejected: %v", err)
	}
}

func TestConnectedServerIDUsesTransportIdentity(t *testing.T) {
	const id = "lbnb:3f09e76b-5583-4888-a4cc-f6d64e180d58"
	if got := ConnectedServerID(&clientPacketConn{serverID: id}); got != id {
		t.Fatalf("connected server ID = %q", got)
	}
	if got := ConnectedServerID(nil); got != "" {
		t.Fatalf("nil transport server ID = %q", got)
	}
}

func newTestClientConn(a *Adapter, id string) *clientPacketConn {
	conn := &clientPacketConn{
		id:                id,
		done:              make(chan struct{}),
		released:          make(chan struct{}),
		stopNotifications: func() {},
		disconnect:        func() {},
	}
	a.register(conn)
	return conn
}

func requireReturns(t *testing.T, what string, call func()) {
	t.Helper()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		call()
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

func TestClientCloseSurvivesDisconnectReportedFromBackend(t *testing.T) {
	a := &Adapter{connections: make(map[string]*clientPacketConn)}
	var device bluetooth.Device
	conn := newTestClientConn(a, device.Address.String())
	disconnects := 0
	conn.disconnect = func() {
		disconnects++
		// BlueZ support calls the connect handler before Disconnect returns.
		a.connectionChanged(device, false)
	}
	requireReturns(t, "Close", func() { _ = conn.Close() })
	requireReturns(t, "second Close", func() { _ = conn.Close() })
	if disconnects != 1 {
		t.Fatalf("native disconnects = %d, want 1", disconnects)
	}
	if len(a.connections) != 0 {
		t.Fatal("closed transport is still registered")
	}
}

func TestDisconnectEventDoesNotWaitForCloseInProgress(t *testing.T) {
	a := &Adapter{connections: make(map[string]*clientPacketConn)}
	var device bluetooth.Device
	conn := newTestClientConn(a, device.Address.String())
	entered, finish := make(chan struct{}), make(chan struct{})
	conn.disconnect = func() {
		close(entered)
		<-finish
	}
	go func() { _ = conn.Close() }()
	<-entered
	// Native callback threads deliver every later Bluetooth event too, so they
	// must not be blocked by a slow teardown elsewhere.
	requireReturns(t, "disconnect event", func() { a.connectionChanged(device, false) })
	close(finish)
	<-conn.released
}

func TestReconnectWaitsForPreviousTransportRelease(t *testing.T) {
	a := &Adapter{connections: make(map[string]*clientPacketConn)}
	conn := newTestClientConn(a, "device")
	if err := a.waitForRelease(context.Background(), "device"); err != nil {
		t.Fatalf("open transport delayed a connection: %v", err)
	}
	entered, finish := make(chan struct{}), make(chan struct{})
	conn.disconnect = func() {
		close(entered)
		<-finish
	}
	go func() { _ = conn.Close() }()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := a.waitForRelease(ctx, "device"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("connection attempt overlapped the previous teardown: %v", err)
	}
	if err := a.waitForRelease(context.Background(), "other"); err != nil {
		t.Fatalf("unrelated device was delayed: %v", err)
	}
	close(finish)
	requireReturns(t, "waitForRelease", func() {
		if err := a.waitForRelease(context.Background(), "device"); err != nil {
			t.Errorf("wait after release: %v", err)
		}
	})
}
