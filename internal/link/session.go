package link

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/Sygmei/LightningBNB/internal/protocol"
)

const (
	DefaultReplayWindow   = 1 << 20
	DefaultResumeTimeout  = 60 * time.Second
	DefaultMaxConnections = 32

	// retransmitInterval is the handshake retry delay and the upper bound of the
	// DATA retransmission timeout, which otherwise follows the measured round
	// trip. minRetransmitTimeout leaves room for delayed ACKs and short radio
	// stalls.
	retransmitInterval       = time.Second
	minRetransmitTimeout     = 200 * time.Millisecond
	heartbeatInterval        = 3 * time.Second
	heartbeatResponseTimeout = 2 * time.Second
	heartbeatFailureLimit    = 2
	heartbeatCheckInterval   = 250 * time.Millisecond
	sendTimeout              = 5 * time.Second
	// Keep enough queued live data and in-flight packets to cover the
	// bandwidth-delay product of desktop BLE links. The previous 16 KiB/32-	// packet limits could cap a high-MTU connection near 50 KiB/s when ACK
	// latency approached 150ms.
	liveWriteWindow            = 64 << 10
	fastRetransmitACKs         = 3
	ackBatchPackets            = 8
	initialFlightWindowPackets = ackBatchPackets
	maxFlightWindowPackets     = 128
	ackMaxDelay                = 40 * time.Millisecond
	sendLoopInterval           = 10 * time.Millisecond
)

var (
	ErrResumeTimeout     = errors.New("BLE resume timeout expired")
	ErrNotConnected      = errors.New("BLE session is not connected")
	ErrSequenceExhausted = errors.New("BLE session byte sequence exhausted")
	ErrCompression       = errors.New("BLE peer does not support requested compression")
)

type Config struct {
	ResumeTimeout  time.Duration
	ReplayWindow   int
	MaxConnections int
	Compression    bool
}

func (cfg Config) normalized() Config {
	if cfg.ResumeTimeout <= 0 {
		cfg.ResumeTimeout = DefaultResumeTimeout
	}
	if cfg.ReplayWindow <= 0 {
		cfg.ReplayWindow = DefaultReplayWindow
	}
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = DefaultMaxConnections
	}
	if cfg.MaxConnections > int(^uint16(0)) {
		cfg.MaxConnections = int(^uint16(0))
	}
	return cfg
}

type binding struct {
	conn              PacketConn
	gen               uint64
	mtu               int
	cancel            context.CancelFunc
	lastRX            time.Time
	lastTX            time.Time
	lastHeartbeat     time.Time
	heartbeatPending  bool
	heartbeatSentAt   time.Time
	heartbeatFailures int
	sendNext          uint64
	retransmitAt      time.Time
	duplicateACK      int
	flightPackets     int

	// Loss recovery lasts until everything sent before the loss was noticed,
	// up to recoverUntil, is acknowledged. The receiver retains packets behind
	// a gap, so only [resendNext, resendUntil) is repeated rather than the whole
	// flight. Duplicate ACKs are ignored meanwhile: they are echoes of the same
	// loss, and answering them with more retransmissions would produce more
	// duplicates indefinitely.
	recoverUntil  uint64
	resendNext    uint64
	resendUntil   uint64
	resendPackets int
	timeouts      int // consecutive retransmission timeouts without progress

	// Round-trip estimate from one timed, never retransmitted packet at a time.
	smoothedRTT time.Duration
	rttVariance time.Duration
	rttSequence uint64
	rttSentAt   time.Time
}

// Session is a reliable, ordered, resumable byte stream over replaceable BLE
// packet connections. It implements net.Conn for the multiplexing layer.
type Session struct {
	mu sync.Mutex

	id     SessionID
	config Config

	txBase uint64
	txNext uint64
	txBuf  []byte
	rxNext uint64
	rxBuf  []byte
	// rxPending retains valid DATA packets that arrived ahead of rxNext. Some
	// desktop GATT stacks deliver write callbacks concurrently even though ATT
	// writes were issued in order. Keeping one bounded reordering window avoids
	// turning that callback scheduling into a retransmission storm.
	rxPending      map[uint64][]byte
	rxPendingBytes int

	current    *binding
	bindGen    uint64
	detachedAt time.Time

	ackDirty         bool
	ackPackets       int
	ackDeadline      time.Time
	pongDirty        bool
	helloReply       []byte
	pendingHelloID   SessionID
	havePendingHello bool
	stats            transportStats

	readDeadline  time.Time
	writeDeadline time.Time

	notify             chan struct{}
	done               chan struct{}
	closed             bool
	err                error
	detachCount        uint64
	lastDetachReason   string
	lastDetachSnapshot TransportSnapshot
}

func NewSession(cfg Config) (*Session, error) {
	var id SessionID
	if _, err := rand.Read(id[:]); err != nil {
		return nil, fmt.Errorf("create session id: %w", err)
	}
	return NewSessionWithID(id, cfg), nil
}

func NewSessionWithID(id SessionID, cfg Config) *Session {
	return &Session{
		id:     id,
		config: cfg.normalized(),
		notify: make(chan struct{}),
		done:   make(chan struct{}),
	}
}

func (s *Session) ID() SessionID {
	return s.id
}

func (s *Session) Config() Config {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.config
}

func (s *Session) Matches(id SessionID) bool {
	return s.id == id
}

func (s *Session) BindClient(ctx context.Context, conn PacketConn) error {
	if conn == nil {
		return errors.New("nil BLE packet connection")
	}
	s.mu.Lock()
	if s.closed {
		err := s.sessionErrorLocked()
		s.mu.Unlock()
		return err
	}
	id := s.id
	rxNext := s.rxNext
	cfg := s.config
	s.mu.Unlock()

	first, second := encodeHello(id, rxNext, cfg, conn.MTU())
	var peerExpected uint64
	var peerCfg Config
	var peerMTU int
	for {
		if err := conn.Send(ctx, first); err != nil {
			return fmt.Errorf("send session identity: %w", err)
		}
		if err := conn.Send(ctx, second); err != nil {
			return fmt.Errorf("send session resume state: %w", err)
		}
		retry := time.NewTimer(retransmitInterval)
	waitForReply:
		for {
			select {
			case <-ctx.Done():
				retry.Stop()
				return ctx.Err()
			case <-retry.C:
				break waitForReply
			case packet, ok := <-conn.Receive():
				if !ok {
					retry.Stop()
					return fmt.Errorf("BLE connection closed during handshake (the server may run an older LightningBNB protocol than v%d)", protocol.Version)
				}
				if len(packet) > 0 && packet[0] == packetReject {
					retry.Stop()
					return &RejectedError{Reason: string(packet[1:])}
				}
				var err error
				peerExpected, peerCfg, peerMTU, err = decodeHelloAck(packet)
				if err == nil {
					retry.Stop()
					break waitForReply
				}
			}
		}
		if peerMTU != 0 {
			break
		}
	}
	if cfg.Compression && !peerCfg.Compression {
		return ErrCompression
	}
	if !cfg.Compression && peerCfg.Compression {
		return ErrHandshake
	}

	s.mu.Lock()
	if err := s.reconcilePeerLocked(peerExpected); err != nil {
		s.mu.Unlock()
		return err
	}
	mtu := min(normalizeMTU(conn.MTU()), peerMTU)
	s.negotiateLocked(peerCfg)
	s.mu.Unlock()
	return s.attach(conn, mtu)
}

func (s *Session) BindServer(ctx context.Context, conn PacketConn, hello Hello) error {
	if !s.Matches(hello.ID) {
		return ErrRejected
	}
	if hello.Compression != s.Config().Compression {
		return ErrCompression
	}
	s.mu.Lock()
	if s.closed {
		err := s.sessionErrorLocked()
		s.mu.Unlock()
		return err
	}
	if err := s.reconcilePeerLocked(hello.ExpectedRemote); err != nil {
		s.mu.Unlock()
		return err
	}
	peerCfg := Config{
		ResumeTimeout:  hello.ResumeTimeout,
		MaxConnections: hello.MaxConnections,
		Compression:    hello.Compression,
	}
	mtu := min(normalizeMTU(conn.MTU()), normalizeMTU(hello.AdvertisedPacketMTU))
	s.negotiateLocked(peerCfg)
	ack := encodeHelloAck(s.rxNext, s.config, mtu)
	s.mu.Unlock()
	if err := conn.Send(ctx, ack); err != nil {
		return fmt.Errorf("send handshake response: %w", err)
	}
	return s.attach(conn, mtu)
}

func (s *Session) attach(conn PacketConn, mtu int) error {
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Now()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		cancel()
		return s.sessionError()
	}
	old := s.current
	s.bindGen++
	b := &binding{
		conn:            conn,
		gen:             s.bindGen,
		mtu:             min(normalizeMTU(conn.MTU()), normalizeMTU(mtu)),
		cancel:          cancel,
		lastRX:          now,
		lastTX:          now,
		heartbeatSentAt: now,
		sendNext:        s.txBase,
		flightPackets:   initialFlightWindowPackets,
	}
	// Pending packets were not cumulatively acknowledged. A replacement binding
	// can use a different MTU and therefore different fragment boundaries, so
	// replay them from the sender instead of retaining incompatible fragments.
	s.rxPending = nil
	s.rxPendingBytes = 0
	s.current = b
	s.detachedAt = time.Time{}
	if s.ackDirty {
		s.ackDeadline = now
	}
	s.signalLocked()
	s.mu.Unlock()
	if old != nil {
		old.cancel()
		_ = old.conn.Close()
	}
	go s.receiveLoop(ctx, b)
	go s.sendLoop(ctx, b)
	go s.heartbeatLoop(ctx, b)
	return nil
}

func (s *Session) receiveLoop(ctx context.Context, b *binding) {
	for {
		select {
		case <-ctx.Done():
			return
		case packet, ok := <-b.conn.Receive():
			if !ok {
				s.failBinding(b, time.Now(), errors.New("BLE receive channel closed"))
				return
			}
			if err := s.handlePacket(b, packet); err != nil {
				s.failBinding(b, time.Now(), fmt.Errorf("receive packet: %w", err))
				return
			}
		}
	}
}

func (s *Session) handlePacket(b *binding, packet []byte) error {
	if len(packet) == 0 {
		return nil
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current != b || s.closed {
		return nil
	}
	b.lastRX = now
	// Any valid packet proves that the ATT path is still alive. Clear an
	// outstanding probe even when the peer is sending data rather than PONG.
	b.heartbeatPending = false
	b.heartbeatFailures = 0
	switch packet[0] {
	case packetData:
		if len(packet) <= 9 {
			return ErrHandshake
		}
		seq := binary.BigEndian.Uint64(packet[1:9])
		payload := packet[9:]
		s.stats.dataRXPackets++
		advancedPackets, buffered, rejected, err := s.acceptDataLocked(seq, payload)
		if err != nil {
			return err
		}
		if rejected {
			s.stats.rejectedDataPackets++
		}
		s.ackDirty = true
		if advancedPackets > 0 {
			s.ackPackets += advancedPackets
			if s.ackDeadline.IsZero() {
				s.ackDeadline = now.Add(ackMaxDelay)
			}
		} else if buffered || rejected {
			// Gaps, duplicates, overlaps, and receive-window pressure need an immediate
			// cumulative ACK so the sender can restart at the expected offset.
			s.ackPackets = ackBatchPackets
			s.ackDeadline = now
		}
		s.signalLocked()
	case packetAck:
		if len(packet) != 9 {
			return ErrHandshake
		}
		if err := s.handleAckLocked(b, binary.BigEndian.Uint64(packet[1:9]), now); err != nil {
			return err
		}
		s.stats.ackRXPackets++
	case packetPing:
		if len(packet) != 1 {
			return ErrHandshake
		}
		s.pongDirty = true
		s.signalLocked()
	case packetPong:
		if len(packet) != 1 {
			return ErrHandshake
		}
		s.stats.heartbeatRX++
		b.lastHeartbeat = now
	case packetClose:
		go s.closeWithError(io.EOF)
	case packetHelloID:
		if len(packet) == 18 && packet[1] == protocol.Version {
			copy(s.pendingHelloID[:], packet[2:])
			s.havePendingHello = true
		}
	case packetHello:
		if (len(packet) != 17 && len(packet) != 18) || !s.havePendingHello || s.pendingHelloID != s.id {
			return nil
		}
		peerCompression := len(packet) == 18 && packet[17]&capabilityCompression != 0
		if (len(packet) == 18 && packet[17]&^knownCapabilities != 0) || peerCompression != s.config.Compression {
			return ErrCompression
		}
		peerExpected := binary.BigEndian.Uint64(packet[1:9])
		if err := s.reconcilePeerLocked(peerExpected); err != nil {
			return err
		}
		peerCfg := Config{
			ResumeTimeout:  time.Duration(binary.BigEndian.Uint32(packet[9:13])) * time.Millisecond,
			MaxConnections: int(binary.BigEndian.Uint16(packet[13:15])),
			Compression:    peerCompression,
		}
		mtu := min(b.mtu, normalizeMTU(int(binary.BigEndian.Uint16(packet[15:17]))))
		s.negotiateLocked(peerCfg)
		b.mtu = min(b.mtu, mtu)
		s.helloReply = encodeHelloAck(s.rxNext, s.config, mtu)
		s.havePendingHello = false
		s.signalLocked()
	case packetReject:
		return ErrRejected
	default:
		return ErrHandshake
	}
	return nil
}

// acceptDataLocked adds one unique packet to the bounded receive window. It
// reports how many packet fragments made the contiguous receive offset advance,
// whether this packet was retained ahead of a gap, and whether it was rejected.
func (s *Session) acceptDataLocked(seq uint64, payload []byte) (advancedPackets int, buffered, rejected bool, err error) {
	if uint64(len(payload)) > ^uint64(0)-seq {
		return 0, false, false, ErrSequenceExhausted
	}
	end := seq + uint64(len(payload))
	if end <= s.rxNext {
		return 0, false, true, nil
	}
	// Retransmission starts at the cumulative ACK, not necessarily an original
	// packet boundary. Keep the unseen suffix of partially delivered packets.
	if seq < s.rxNext {
		payload = payload[s.rxNext-seq:]
		seq = s.rxNext
	}
	if end-s.rxNext > uint64(s.config.ReplayWindow) {
		return 0, false, true, nil
	}
	overlap := 0
	for pendingSeq, pendingPayload := range s.rxPending {
		pendingEnd := pendingSeq + uint64(len(pendingPayload))
		if seq < pendingEnd && pendingSeq < end {
			if seq != s.rxNext {
				return 0, false, true, nil
			}
			// A gap-filling replay may span retained fragments. Validate and
			// count their overlap once, instead of rejecting the only packet
			// that can unblock the receive window.
			n := min(end, pendingEnd) - pendingSeq
			if !bytes.Equal(payload[pendingSeq-seq:pendingSeq-seq+n], pendingPayload[:n]) {
				return 0, false, false, errors.New("conflicting replay data")
			}
			overlap += int(n)
		}
	}
	if len(s.rxBuf)+s.rxPendingBytes+len(payload)-overlap > s.config.ReplayWindow {
		return 0, false, true, nil
	}

	if seq > s.rxNext {
		if len(s.rxPending) >= maxFlightWindowPackets {
			return 0, false, true, nil
		}
		if s.rxPending == nil {
			s.rxPending = make(map[uint64][]byte)
		}
		s.rxPending[seq] = append([]byte(nil), payload...)
		s.rxPendingBytes += len(payload)
		s.stats.dataRXBytes += uint64(len(payload))
		s.stats.outOfOrderDataPackets++
		return 0, true, false, nil
	}

	// Remove covered fragments and preserve any suffix beyond this packet.
	var suffix []byte
	for pendingSeq, pendingPayload := range s.rxPending {
		if pendingSeq >= end {
			continue
		}
		delete(s.rxPending, pendingSeq)
		s.rxPendingBytes -= len(pendingPayload)
		if pendingEnd := pendingSeq + uint64(len(pendingPayload)); pendingEnd > end {
			suffix = pendingPayload[end-pendingSeq:]
		}
	}
	if len(suffix) > 0 {
		s.rxPending[end] = suffix
		s.rxPendingBytes += len(suffix)
	}
	s.rxBuf = append(s.rxBuf, payload...)
	s.rxNext = end
	s.stats.dataRXBytes += uint64(len(payload) - overlap)
	advancedPackets = 1
	for {
		pending, ok := s.rxPending[s.rxNext]
		if !ok {
			break
		}
		delete(s.rxPending, s.rxNext)
		s.rxPendingBytes -= len(pending)
		s.rxBuf = append(s.rxBuf, pending...)
		s.rxNext += uint64(len(pending))
		advancedPackets++
	}
	if len(s.rxPending) == 0 {
		s.rxPending = nil
	}
	s.signalLocked()
	return advancedPackets, false, false, nil
}

func (s *Session) sendLoop(ctx context.Context, b *binding) {
	ticker := time.NewTicker(sendLoopInterval)
	defer ticker.Stop()
	for {
		s.mu.Lock()
		if s.current != b || s.closed {
			s.mu.Unlock()
			return
		}
		notify := s.notify
		now := time.Now()
		packet := s.nextPacketLocked(b, now)
		s.mu.Unlock()

		if packet == nil {
			select {
			case <-ctx.Done():
				return
			case <-notify:
			case <-ticker.C:
			}
			continue
		}
		sendCtx, cancel := context.WithTimeout(ctx, sendTimeout)
		sendStarted := time.Now()
		err := b.conn.Send(sendCtx, packet)
		sendDuration := time.Since(sendStarted)
		cancel()
		s.mu.Lock()
		s.stats.sendCalls++
		s.stats.sendDuration += sendDuration
		if sendDuration > s.stats.maxSendDuration {
			s.stats.maxSendDuration = sendDuration
		}
		if err == nil {
			switch packet[0] {
			case packetData:
				s.stats.dataTXPackets++
				s.stats.dataTXBytes += uint64(len(packet) - 9)
			case packetAck:
				s.stats.ackTXPackets++
			}
		}
		if s.current == b && err == nil {
			b.lastTX = time.Now()
		}
		s.mu.Unlock()
		if err != nil {
			s.failBinding(b, time.Now(), fmt.Errorf("send packet type %d: %w", packet[0], err))
			return
		}
	}
}

func (s *Session) nextPacketLocked(b *binding, now time.Time) []byte {
	if len(s.helloReply) > 0 {
		packet := append([]byte(nil), s.helloReply...)
		s.helloReply = nil
		return packet
	}
	if s.pongDirty {
		s.pongDirty = false
		return []byte{packetPong}
	}
	if s.ackDirty && (s.ackPackets >= ackBatchPackets || s.ackDeadline.IsZero() || !now.Before(s.ackDeadline)) {
		s.ackDirty = false
		s.ackPackets = 0
		s.ackDeadline = time.Time{}
		packet := make([]byte, 9)
		packet[0] = packetAck
		binary.BigEndian.PutUint64(packet[1:], s.rxNext)
		return packet
	}
	if b.sendNext < s.txBase || b.sendNext > s.txNext {
		b.sendNext = s.txBase
		b.retransmitAt = time.Time{}
		b.duplicateACK = 0
	}
	if b.sendNext > s.txBase && !b.retransmitAt.IsZero() && !now.Before(b.retransmitAt) {
		s.beginRecoveryLocked(b)
		b.timeouts++
		b.retransmitAt = now.Add(retransmitTimeout(b))
		s.stats.retransmissions++
	}
	payloadSize := dataPayloadSize(b)
	b.resendNext = max(b.resendNext, s.txBase)
	if b.resendNext < b.resendUntil {
		packet := s.dataPacketLocked(b.resendNext, min(payloadSize, int(b.resendUntil-b.resendNext)))
		b.resendNext += uint64(len(packet) - 9)
		return packet
	}
	// Start with one ACK batch, then grow only while cumulative ACKs advance.
	// The bounded adaptive window hides ACK latency without letting a complete
	// 16 KiB live buffer enter CoreBluetooth and starve reverse control traffic.
	flightPackets := b.flightPackets
	if flightPackets < initialFlightWindowPackets {
		flightPackets = initialFlightWindowPackets
		b.flightPackets = flightPackets
	}
	flightWindow := uint64(payloadSize * flightPackets)
	windowEnd := min(s.txNext, s.txBase+flightWindow)
	if b.sendNext < windowEnd {
		payloadSize = min(payloadSize, int(windowEnd-b.sendNext))
		packet := s.dataPacketLocked(b.sendNext, payloadSize)
		if b.sendNext == s.txBase && b.retransmitAt.IsZero() {
			b.retransmitAt = now.Add(retransmitTimeout(b))
		}
		b.sendNext += uint64(payloadSize)
		if b.rttSentAt.IsZero() && s.txBase >= b.recoverUntil {
			b.rttSentAt = now
			b.rttSequence = b.sendNext
		}
		return packet
	}
	return nil
}

func dataPayloadSize(b *binding) int { return max(b.mtu-9, 1) }

func (s *Session) dataPacketLocked(seq uint64, size int) []byte {
	packet := make([]byte, 9+size)
	packet[0] = packetData
	binary.BigEndian.PutUint64(packet[1:9], seq)
	start := int(seq - s.txBase)
	copy(packet[9:], s.txBuf[start:start+size])
	return packet
}

// beginRecoveryLocked schedules the missing packet at txBase and slows down
// once per loss event, however many duplicate ACKs that event produces.
func (s *Session) beginRecoveryLocked(b *binding) {
	b.recoverUntil = max(b.recoverUntil, b.sendNext)
	s.resendLocked(b, 1)
	b.duplicateACK = 0
	// An ACK can no longer be attributed to one particular transmission.
	b.rttSentAt = time.Time{}
	reduceFlightWindow(b)
}

// resendLocked repeats the given number of packets from txBase, which is the
// first byte the receiver is missing. Data sent since the loss is left alone.
func (s *Session) resendLocked(b *binding, packets int) {
	b.resendPackets = min(packets, max(b.flightPackets, initialFlightWindowPackets))
	b.resendNext = s.txBase
	b.resendUntil = min(s.txBase+uint64(b.resendPackets*dataPayloadSize(b)), b.recoverUntil)
}

// continueRecoveryLocked picks what to repeat after an ACK that advanced but
// stopped short of recoverUntil, exposing the next missing packet.
func (s *Session) continueRecoveryLocked(b *binding) {
	switch {
	case s.txBase > b.resendUntil:
		// The ACK jumped over retained packets, so losses are isolated.
		s.resendLocked(b, 1)
	case s.txBase == b.resendUntil:
		// Nothing behind the repeated packets was retained. This is a run of
		// losses; probe further each round trip instead of one packet at a time.
		s.resendLocked(b, 2*b.resendPackets)
	}
}

// retransmitTimeout follows the measured round trip (RFC 6298) and backs off
// while no ACK advances. It never exceeds the fixed interval used before the
// first measurement.
func retransmitTimeout(b *binding) time.Duration {
	if b.smoothedRTT == 0 {
		return retransmitInterval
	}
	timeout := max(minRetransmitTimeout, b.smoothedRTT+4*b.rttVariance)
	for range b.timeouts {
		if timeout >= retransmitInterval {
			break
		}
		timeout *= 2
	}
	return min(timeout, retransmitInterval)
}

func updateRTT(b *binding, sample time.Duration) {
	if b.smoothedRTT == 0 {
		b.smoothedRTT = max(sample, 1)
		b.rttVariance = sample / 2
		return
	}
	b.rttVariance = (3*b.rttVariance + (b.smoothedRTT - sample).Abs()) / 4
	b.smoothedRTT = max((7*b.smoothedRTT+sample)/8, 1)
}

// heartbeatLoop actively probes the binding independently of application
// traffic. This is separate from sendLoop so a GATT implementation that stops
// delivering notifications or blocks a data write cannot also prevent
// liveness detection. A successful PONG (or any other valid packet) resets the
// failure count. After two unanswered probes the binding is detached and the
// application reconnect loop can attach a replacement without discarding the
// resumable session.
func (s *Session) heartbeatLoop(ctx context.Context, b *binding) {
	ticker := time.NewTicker(heartbeatCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		now := time.Now()
		s.mu.Lock()
		if s.current != b || s.closed {
			s.mu.Unlock()
			return
		}
		probe, detach := s.heartbeatCheckLocked(b, now)
		s.mu.Unlock()
		if detach {
			s.failBinding(b, now, errors.New("heartbeat response failure limit reached"))
			return
		}
		if !probe {
			continue
		}

		sendCtx, cancel := context.WithTimeout(ctx, heartbeatResponseTimeout)
		sendStarted := time.Now()
		err := b.conn.Send(sendCtx, []byte{packetPing})
		sendDuration := time.Since(sendStarted)
		cancel()
		s.mu.Lock()
		s.stats.sendCalls++
		s.stats.sendDuration += sendDuration
		if sendDuration > s.stats.maxSendDuration {
			s.stats.maxSendDuration = sendDuration
		}
		if err == nil {
			s.stats.heartbeatTX++
		}
		detach = s.heartbeatSendResultLocked(b, sendStarted, time.Now(), err)
		s.mu.Unlock()
		if detach {
			s.failBinding(b, time.Now(), fmt.Errorf("send heartbeat: %w", err))
			return
		}
	}
}

func (s *Session) heartbeatSendResultLocked(b *binding, started, finished time.Time, err error) bool {
	if s.current != b || s.closed {
		return false
	}
	if err == nil {
		b.lastTX = finished
		if b.heartbeatPending {
			// Allow a full response interval after the write actually completes.
			b.heartbeatSentAt = finished
		}
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) && !b.lastRX.Before(started) {
		// ACK/DATA/PONG received while this probe waited for the send slot
		// already proves liveness. Do not drop a productive bulk transfer.
		b.heartbeatPending = false
		b.heartbeatFailures = 0
		b.heartbeatSentAt = finished
		return false
	}
	return true
}

// heartbeatCheckLocked decides whether the next probe should be sent. It is
// kept deterministic so stalled-link behavior can be tested without waiting
// through real heartbeat intervals.
func (s *Session) heartbeatCheckLocked(b *binding, now time.Time) (probe, detach bool) {
	probeAfterFailure := false
	if b.heartbeatPending {
		if now.Sub(b.heartbeatSentAt) < heartbeatResponseTimeout {
			return false, false
		}
		b.heartbeatPending = false
		b.heartbeatFailures++
		s.stats.heartbeatFailures++
		if b.heartbeatFailures >= heartbeatFailureLimit {
			return false, true
		}
		probeAfterFailure = true
	}
	if !probeAfterFailure && !b.heartbeatSentAt.IsZero() && now.Sub(b.heartbeatSentAt) < heartbeatInterval {
		return false, false
	}
	b.heartbeatPending = true
	b.heartbeatSentAt = now
	return true, false
}

func (s *Session) failBinding(b *binding, detachedAt time.Time, reason error) {
	s.mu.Lock()
	if s.current != b || s.closed {
		s.mu.Unlock()
		return
	}
	s.detachedAt = detachedAt
	s.detachCount++
	s.lastDetachReason = reason.Error()
	s.lastDetachSnapshot = s.transportSnapshotLocked()
	s.lastDetachSnapshot.Bound = false
	s.lastDetachSnapshot.ResumeRemaining = s.config.ResumeTimeout
	s.current = nil
	b.cancel()
	s.signalLocked()
	timeout := s.config.ResumeTimeout
	s.mu.Unlock()
	go s.expireAfter(detachedAt, timeout)
	_ = b.conn.Close()
}

func (s *Session) expireAfter(detachedAt time.Time, timeout time.Duration) {
	delay := time.Until(detachedAt.Add(timeout))
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-s.done:
			return
		}
	}
	s.mu.Lock()
	shouldClose := !s.closed && s.current == nil && s.detachedAt.Equal(detachedAt)
	s.mu.Unlock()
	if shouldClose {
		s.closeWithError(ErrResumeTimeout)
	}
}

func (s *Session) reconcilePeerLocked(expected uint64) error {
	if err := validatePeerExpected(s.txBase, s.txNext, expected); err != nil {
		return err
	}
	delta := int(expected - s.txBase)
	if delta > 0 {
		s.txBuf = s.txBuf[delta:]
		s.txBase = expected
		s.signalLocked()
	}
	return nil
}

func (s *Session) handleAckLocked(b *binding, expected uint64, now time.Time) error {
	if expected < s.txBase {
		return nil
	}
	previousBase := s.txBase
	if err := s.reconcilePeerLocked(expected); err != nil {
		return err
	}
	if s.txBase > previousBase {
		b.duplicateACK = 0
		b.timeouts = 0
		if !b.rttSentAt.IsZero() && s.txBase >= b.rttSequence {
			updateRTT(b, now.Sub(b.rttSentAt))
			b.rttSentAt = time.Time{}
		}
		if b.flightPackets < initialFlightWindowPackets {
			b.flightPackets = initialFlightWindowPackets
		} else if b.flightPackets < maxFlightWindowPackets {
			b.flightPackets++
		}
		if b.sendNext < s.txBase {
			b.sendNext = s.txBase
		}
		if s.txBase < b.recoverUntil {
			s.continueRecoveryLocked(b)
		} else {
			b.resendUntil = s.txBase
		}
		if b.sendNext > s.txBase {
			b.retransmitAt = now.Add(retransmitTimeout(b))
		} else {
			b.retransmitAt = time.Time{}
		}
		return nil
	}
	if expected == s.txBase && b.sendNext > s.txBase && s.txBase >= b.recoverUntil {
		b.duplicateACK++
		if b.duplicateACK >= fastRetransmitACKs {
			s.beginRecoveryLocked(b)
			b.retransmitAt = now.Add(retransmitTimeout(b))
			s.stats.fastRetransmissions++
			s.signalLocked()
		}
	}
	return nil
}

func reduceFlightWindow(b *binding) {
	flightPackets := b.flightPackets
	if flightPackets < initialFlightWindowPackets {
		flightPackets = initialFlightWindowPackets
	}
	b.flightPackets = max(initialFlightWindowPackets, flightPackets/2)
}

func (s *Session) negotiateLocked(peer Config) {
	if peer.ResumeTimeout > 0 && peer.ResumeTimeout < s.config.ResumeTimeout {
		s.config.ResumeTimeout = peer.ResumeTimeout
	}
	if peer.MaxConnections > 0 && peer.MaxConnections < s.config.MaxConnections {
		s.config.MaxConnections = peer.MaxConnections
	}
	s.config.Compression = s.config.Compression && peer.Compression
}

func (s *Session) IsBound() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current != nil && !s.closed
}

// PacketMTU returns the effective packet size negotiated for the current BLE
// binding. It returns zero while the session is disconnected.
func (s *Session) PacketMTU() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.current == nil || s.closed {
		return 0
	}
	return s.current.mtu
}

func (s *Session) WaitBound(ctx context.Context) error {
	for {
		s.mu.Lock()
		if s.closed {
			err := s.sessionErrorLocked()
			s.mu.Unlock()
			return err
		}
		if s.current != nil {
			s.mu.Unlock()
			return nil
		}
		notify := s.notify
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notify:
		}
	}
}

func (s *Session) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		s.mu.Lock()
		if len(s.rxBuf) > 0 {
			n := copy(p, s.rxBuf)
			s.rxBuf = s.rxBuf[n:]
			s.signalLocked()
			s.mu.Unlock()
			return n, nil
		}
		if s.closed {
			err := s.sessionErrorLocked()
			s.mu.Unlock()
			return 0, err
		}
		notify := s.notify
		deadline := s.readDeadline
		s.mu.Unlock()
		if err := waitForSignal(notify, s.done, deadline); err != nil {
			return 0, err
		}
	}
}

func (s *Session) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		s.mu.Lock()
		if s.closed {
			err := s.sessionErrorLocked()
			s.mu.Unlock()
			return written, err
		}
		space := s.config.ReplayWindow - len(s.txBuf)
		if s.current != nil {
			space = min(space, liveWriteWindow-len(s.txBuf))
		}
		if space > 0 {
			n := min(space, len(p))
			if uint64(n) > ^uint64(0)-s.txNext {
				s.mu.Unlock()
				return written, ErrSequenceExhausted
			}
			s.txBuf = append(s.txBuf, p[:n]...)
			s.txNext += uint64(n)
			written += n
			p = p[n:]
			s.signalLocked()
			s.mu.Unlock()
			continue
		}
		notify := s.notify
		deadline := s.writeDeadline
		s.mu.Unlock()
		if err := waitForSignal(notify, s.done, deadline); err != nil {
			return written, err
		}
	}
	return written, nil
}

func (s *Session) Close() error {
	s.mu.Lock()
	b := s.current
	s.mu.Unlock()
	if b != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = b.conn.Send(ctx, []byte{packetClose})
		cancel()
	}
	s.closeWithError(io.EOF)
	return nil
}

func (s *Session) closeWithError(err error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.err = err
	b := s.current
	s.current = nil
	close(s.done)
	s.signalLocked()
	s.mu.Unlock()
	if b != nil {
		b.cancel()
		_ = b.conn.Close()
	}
}

func (s *Session) Done() <-chan struct{} { return s.done }

func (s *Session) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *Session) LocalAddr() net.Addr  { return sessionAddr("local") }
func (s *Session) RemoteAddr() net.Addr { return sessionAddr("remote") }

func (s *Session) SetDeadline(deadline time.Time) error {
	s.mu.Lock()
	s.readDeadline = deadline
	s.writeDeadline = deadline
	s.signalLocked()
	s.mu.Unlock()
	return nil
}

func (s *Session) SetReadDeadline(deadline time.Time) error {
	s.mu.Lock()
	s.readDeadline = deadline
	s.signalLocked()
	s.mu.Unlock()
	return nil
}

func (s *Session) SetWriteDeadline(deadline time.Time) error {
	s.mu.Lock()
	s.writeDeadline = deadline
	s.signalLocked()
	s.mu.Unlock()
	return nil
}

func (s *Session) signalLocked() {
	close(s.notify)
	s.notify = make(chan struct{})
}

func (s *Session) sessionError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionErrorLocked()
}

func (s *Session) sessionErrorLocked() error {
	if s.err == nil || errors.Is(s.err, io.EOF) {
		return io.EOF
	}
	return s.err
}

func waitForSignal(notify, done <-chan struct{}, deadline time.Time) error {
	if deadline.IsZero() {
		select {
		case <-notify:
			return nil
		case <-done:
			return nil
		}
	}
	delay := time.Until(deadline)
	if delay <= 0 {
		return timeoutError{}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-notify:
		return nil
	case <-done:
		return nil
	case <-timer.C:
		return timeoutError{}
	}
}

type sessionAddr string

func (a sessionAddr) Network() string { return "lightningbnb" }
func (a sessionAddr) String() string  { return string(a) }

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }
