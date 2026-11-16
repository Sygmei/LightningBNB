package link

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestBusyRejectRoundTripAndCompatibility(t *testing.T) {
	for _, remaining := range []time.Duration{0, time.Millisecond, 60 * time.Second, time.Hour} {
		client, server := fakePacketPair(20, 20)
		if err := SendBusy(context.Background(), server, remaining); err != nil {
			t.Fatal(err)
		}
		select {
		case packet := <-client.Receive():
			if len(packet) > 20 || packet[0] != packetReject {
				t.Fatalf("invalid bootstrap reject: %v", packet)
			}
			err := fmt.Errorf("handshake: %w", &RejectedError{Reason: string(packet[1:])})
			got, busy := BusyRemaining(err)
			if !busy || got != remaining || !errors.Is(err, ErrRejected) {
				t.Fatalf("got %s busy=%t error=%v; want %s", got, busy, err, remaining)
			}
		case <-time.After(time.Second):
			t.Fatal("busy reject not delivered")
		}
		_ = client.Close()
	}
}

func TestBusyRejectIgnoresMalformedOrOtherReasons(t *testing.T) {
	for _, reason := range []string{"busy", "busy 0", "busy -1", "busy 4294967296", "busy text", "resume failed", "compression off"} {
		if _, busy := BusyRemaining(&RejectedError{Reason: reason}); busy {
			t.Errorf("accepted %q as a busy countdown", reason)
		}
	}
}

func TestBusyHandshakeDoesNotDiscardClientSession(t *testing.T) {
	client, err := NewSession(Config{ResumeTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	id := client.ID()
	clientConn, serverConn := fakePacketPair(20, 20)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	serverResult := make(chan error, 1)
	go func() {
		_, err := ReadHello(ctx, serverConn)
		if err == nil {
			err = SendBusy(ctx, serverConn, 500*time.Millisecond)
		}
		serverResult <- err
	}()
	if remaining, busy := BusyRemaining(client.BindClient(ctx, clientConn)); !busy || remaining != 500*time.Millisecond {
		t.Fatalf("busy handshake: remaining=%s busy=%t", remaining, busy)
	}
	if err := <-serverResult; err != nil {
		t.Fatal(err)
	}
	_ = clientConn.Close()
	server := NewSessionWithID(id, Config{ResumeTimeout: time.Second})
	defer server.Close()
	nextClient, nextServer := fakePacketPair(64, 64)
	bindPair(t, client, server, nextClient, nextServer)
	if client.ID() != id || !client.IsBound() {
		t.Fatal("busy retry discarded session identity or failed to bind")
	}
}
