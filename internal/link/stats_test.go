package link

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

func TestDetachPreservesDiagnosticsAndResumeBudgetAcrossRebind(t *testing.T) {
	client, server, _, _ := newSessionPair(t, Config{ResumeTimeout: time.Second, ReplayWindow: 4096})
	defer client.Close()
	defer server.Close()
	client.mu.Lock()
	binding := client.current
	client.stats.retransmissions = 7
	client.mu.Unlock()
	client.failBinding(binding, time.Now(), io.ErrUnexpectedEOF)
	snapshot := client.TransportSnapshot()
	detached := client.LastDetachSnapshot()
	if snapshot.Bound || snapshot.ResumeRemaining <= 0 || snapshot.ResumeRemaining > time.Second {
		t.Fatalf("invalid detached state: %+v", snapshot)
	}
	if detached.PacketMTU == 0 || detached.LastReceived.IsZero() || detached.Retransmissions != 7 || detached.LastDetachReason != io.ErrUnexpectedEOF.Error() {
		t.Fatalf("lost detach diagnostics: %+v", detached)
	}
	nextClient, nextServer := fakePacketPair(40, 40)
	bindPair(t, client, server, nextClient, nextServer)
	if got := client.TransportSnapshot(); !got.Bound || got.ResumeRemaining != 0 || !got.DetachedAt.IsZero() {
		t.Fatalf("invalid rebound state: %+v", got)
	}
	if got := client.LastDetachSnapshot(); got != detached {
		t.Fatalf("rebind changed historical snapshot: %+v", got)
	}
}

func TestTransportSnapshotTracksPacketsACKsAndOutstandingBytes(t *testing.T) {
	client, server, _, _ := newSessionPair(t, Config{ReplayWindow: 4096})
	defer client.Close()
	defer server.Close()

	payload := make([]byte, 2048)
	writeDone := make(chan error, 1)
	go func() {
		_, err := client.Write(payload)
		writeDone <- err
	}()
	if _, err := io.ReadFull(server, make([]byte, len(payload))); err != nil {
		t.Fatal(err)
	}
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Second)
	for client.TransportSnapshot().OutstandingBytes != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	clientStats := client.TransportSnapshot()
	serverStats := server.TransportSnapshot()
	if clientStats.DataTXPackets == 0 || clientStats.DataTXBytes < uint64(len(payload)) || clientStats.ACKRXPackets == 0 {
		t.Fatalf("client transport stats = %+v", clientStats)
	}
	if serverStats.DataRXPackets == 0 || serverStats.DataRXBytes != uint64(len(payload)) || serverStats.ACKTXPackets == 0 {
		t.Fatalf("server transport stats = %+v", serverStats)
	}
	if clientStats.OutstandingBytes != 0 {
		t.Fatalf("client still has %d outstanding bytes", clientStats.OutstandingBytes)
	}
	if clientStats.SendCalls < clientStats.DataTXPackets {
		t.Fatalf("client send stats = %+v", clientStats)
	}
}

// slowConn makes every send take a known time.
type slowConn struct {
	PacketConn
	delay time.Duration
}

func (c slowConn) Send(ctx context.Context, packet []byte) error {
	time.Sleep(c.delay)
	return c.PacketConn.Send(ctx, packet)
}

// The fake clock matters: the Windows clock only advances every 0.5 to 16 ms,
// so an in-memory send measured with it usually lasts exactly zero.
func TestTransportSnapshotTracksSendDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const delay = 3 * time.Millisecond
		client, err := NewSession(Config{})
		if err != nil {
			t.Fatal(err)
		}
		server := NewSessionWithID(client.ID(), Config{})
		clientConn, serverConn := fakePacketPair(80, 64)
		bindPair(t, client, server, slowConn{clientConn, delay}, serverConn)
		// Fake time stops with this function, so let sleeping goroutines notice
		// the closed link first. Deferred calls run last to first.
		defer time.Sleep(time.Second)
		defer server.Close()
		defer client.Close()

		if _, err := client.Write(make([]byte, 2048)); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(server, make([]byte, 2048)); err != nil {
			t.Fatal(err)
		}

		stats := client.TransportSnapshot()
		if stats.SendCalls == 0 || stats.MaxSendDuration != delay || stats.SendDuration != time.Duration(stats.SendCalls)*delay {
			t.Fatalf("send timing = %d calls, total %s, longest %s, want %s each",
				stats.SendCalls, stats.SendDuration, stats.MaxSendDuration, delay)
		}
	})
}
