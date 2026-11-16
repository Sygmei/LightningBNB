package app

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/Sygmei/LightningBNB/internal/link"
)

const transportDebugInterval = time.Second

func startLinkFailureReporter(ctx context.Context, session *link.Session, logf func(string, ...any)) {
	var reported uint64
	startLinkHealthReporter(ctx, session, func(snapshot link.TransportSnapshot) {
		if snapshot.DetachCount > reported {
			detached := session.LastDetachSnapshot()
			logf("BLE link detached: %s; session=%s preserving session for reconnect; resume-remaining=%s last-rx-age=%s transport-totals %s",
				detached.LastDetachReason, sessionLabel(session), snapshot.ResumeRemaining.Round(time.Millisecond),
				detached.DetachedAt.Sub(detached.LastReceived).Round(time.Millisecond), formatTransportDebug(detached, link.TransportSnapshot{}))
			reported = snapshot.DetachCount
		}
	})
}

// Log a fingerprint rather than the resumable session identifier itself.
func sessionLabel(session *link.Session) string {
	id := session.ID()
	digest := sha256.Sum256(id[:])
	return fmt.Sprintf("%x", digest[:4])
}

func startLinkHealthReporter(parent context.Context, session *link.Session, report func(link.TransportSnapshot)) {
	if session == nil || report == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			report(session.TransportSnapshot())
			select {
			case <-parent.Done():
				return
			case <-session.Done():
				report(session.TransportSnapshot())
				return
			case <-ticker.C:
			}
		}
	}()
}

func startTransportDebugReporter(parent context.Context, session *link.Session, logf func(string, ...any)) {
	if session == nil || logf == nil {
		return
	}
	go func() {
		ticker := time.NewTicker(transportDebugInterval)
		defer ticker.Stop()
		previous := session.TransportSnapshot()
		for {
			select {
			case <-parent.Done():
				return
			case <-session.Done():
				logf("transport final %s", formatTransportDebug(session.TransportSnapshot(), previous))
				return
			case <-ticker.C:
				current := session.TransportSnapshot()
				logf("transport %s", formatTransportDebug(current, previous))
				previous = current
			}
		}
	}()
}

func formatTransportDebug(current, previous link.TransportSnapshot) string {
	sendCalls := delta(current.SendCalls, previous.SendCalls)
	sendDuration := current.SendDuration - previous.SendDuration
	if sendDuration < 0 {
		sendDuration = 0
	}
	averageSend := time.Duration(0)
	if sendCalls > 0 {
		averageSend = sendDuration / time.Duration(sendCalls)
	}
	return fmt.Sprintf(
		"mtu=%d data-tx=%dpkts/%s data-rx=%dpkts/%s ack-tx=%d ack-rx=%d hb-tx=%d hb-rx=%d hb-fail=%d rtx=%d fast-rtx=%d ooo=%d rejected=%d send-api-avg=%s send-api-max=%s outstanding=%s flight=%s cwnd=%dpkts rx-buffer=%s binding-rx-dropped=%d",
		current.PacketMTU,
		delta(current.DataTXPackets, previous.DataTXPackets),
		formatBytes(float64(delta(current.DataTXBytes, previous.DataTXBytes))),
		delta(current.DataRXPackets, previous.DataRXPackets),
		formatBytes(float64(delta(current.DataRXBytes, previous.DataRXBytes))),
		delta(current.ACKTXPackets, previous.ACKTXPackets),
		delta(current.ACKRXPackets, previous.ACKRXPackets),
		delta(current.HeartbeatTX, previous.HeartbeatTX),
		delta(current.HeartbeatRX, previous.HeartbeatRX),
		delta(current.HeartbeatFailures, previous.HeartbeatFailures),
		delta(current.Retransmissions, previous.Retransmissions),
		delta(current.FastRetransmissions, previous.FastRetransmissions),
		delta(current.OutOfOrderDataPackets, previous.OutOfOrderDataPackets),
		delta(current.RejectedDataPackets, previous.RejectedDataPackets),
		averageSend.Round(time.Microsecond),
		current.MaxSendDuration.Round(time.Microsecond),
		formatBytes(float64(current.OutstandingBytes)),
		formatBytes(float64(current.FlightBytes)),
		current.FlightLimitPackets,
		formatBytes(float64(current.BufferedRXBytes)),
		current.TransportDroppedPackets,
	)
}
