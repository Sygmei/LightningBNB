package link

import "time"

// TransportSnapshot exposes diagnostic counters for the reliable BLE link.
// Payload traffic accounting remains in internal/traffic; these values include
// link framing and are intended only for troubleshooting transport stalls.
type TransportSnapshot struct {
	Bound                        bool
	DetachCount                  uint64
	LastDetachReason             string
	DetachedAt                   time.Time
	ResumeRemaining              time.Duration
	HeartbeatPending             bool
	HeartbeatConsecutiveFailures int
	LastReceived                 time.Time
	LastHeartbeat                time.Time
	DataTXPackets                uint64
	DataTXBytes                  uint64
	DataRXPackets                uint64
	DataRXBytes                  uint64
	ACKTXPackets                 uint64
	ACKRXPackets                 uint64
	HeartbeatTX                  uint64
	HeartbeatRX                  uint64
	HeartbeatFailures            uint64
	Retransmissions              uint64
	FastRetransmissions          uint64
	OutOfOrderDataPackets        uint64
	RejectedDataPackets          uint64
	SendCalls                    uint64
	SendDuration                 time.Duration
	MaxSendDuration              time.Duration
	OutstandingBytes             uint64
	FlightBytes                  uint64
	FlightLimitPackets           int
	BufferedRXBytes              uint64
	PacketMTU                    int
	TransportDroppedPackets      uint64
}

type transportStats struct {
	dataTXPackets         uint64
	dataTXBytes           uint64
	dataRXPackets         uint64
	dataRXBytes           uint64
	ackTXPackets          uint64
	ackRXPackets          uint64
	heartbeatTX           uint64
	heartbeatRX           uint64
	heartbeatFailures     uint64
	retransmissions       uint64
	fastRetransmissions   uint64
	outOfOrderDataPackets uint64
	rejectedDataPackets   uint64
	sendCalls             uint64
	sendDuration          time.Duration
	maxSendDuration       time.Duration
}

func (s *Session) TransportSnapshot() TransportSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transportSnapshotLocked()
}

// LastDetachSnapshot preserves the binding's state before it is removed,
// including MTU, last receive time and in-flight bytes, even after a rebind.
func (s *Session) LastDetachSnapshot() TransportSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastDetachSnapshot
}

func (s *Session) transportSnapshotLocked() TransportSnapshot {

	snapshot := TransportSnapshot{
		Bound:                 s.current != nil && !s.closed,
		DetachCount:           s.detachCount,
		LastDetachReason:      s.lastDetachReason,
		DetachedAt:            s.detachedAt,
		DataTXPackets:         s.stats.dataTXPackets,
		DataTXBytes:           s.stats.dataTXBytes,
		DataRXPackets:         s.stats.dataRXPackets,
		DataRXBytes:           s.stats.dataRXBytes,
		ACKTXPackets:          s.stats.ackTXPackets,
		ACKRXPackets:          s.stats.ackRXPackets,
		HeartbeatTX:           s.stats.heartbeatTX,
		HeartbeatRX:           s.stats.heartbeatRX,
		HeartbeatFailures:     s.stats.heartbeatFailures,
		Retransmissions:       s.stats.retransmissions,
		FastRetransmissions:   s.stats.fastRetransmissions,
		OutOfOrderDataPackets: s.stats.outOfOrderDataPackets,
		RejectedDataPackets:   s.stats.rejectedDataPackets,
		SendCalls:             s.stats.sendCalls,
		SendDuration:          s.stats.sendDuration,
		MaxSendDuration:       s.stats.maxSendDuration,
		OutstandingBytes:      s.txNext - s.txBase,
		BufferedRXBytes:       uint64(len(s.rxBuf) + s.rxPendingBytes),
	}
	if s.current == nil && !s.closed && !s.detachedAt.IsZero() {
		snapshot.ResumeRemaining = max(0, time.Until(s.detachedAt.Add(s.config.ResumeTimeout)))
	}
	if s.current != nil {
		if diagnostics, ok := s.current.conn.(interface{ DroppedPackets() uint64 }); ok {
			snapshot.TransportDroppedPackets = diagnostics.DroppedPackets()
		}
		snapshot.HeartbeatPending = s.current.heartbeatPending
		snapshot.HeartbeatConsecutiveFailures = s.current.heartbeatFailures
		snapshot.LastReceived = s.current.lastRX
		snapshot.LastHeartbeat = s.current.lastHeartbeat
		snapshot.PacketMTU = s.current.mtu
		snapshot.FlightLimitPackets = max(initialFlightWindowPackets, s.current.flightPackets)
		if s.current.sendNext > s.txBase {
			snapshot.FlightBytes = s.current.sendNext - s.txBase
		}
	}
	return snapshot
}
