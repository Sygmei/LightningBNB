package link

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// radioProfile shapes a simulated GATT link. Queued packets leave in bursts,
// once per connection interval and spaced as they are on air. The spacing
// matters: it lets a receiver answer every packet separately, which is what
// turns one loss into many duplicate ACKs.
type radioProfile struct {
	// drop decides the fate of the nth packet (from 1) at a time since the link
	// was created. Nil keeps everything.
	drop func(n int, at time.Duration) bool
	swap float64 // probability of exchanging neighbors inside a burst
}

const (
	radioInterval        = 30 * time.Millisecond
	radioPacketsPerEvent = 12
	radioPacketGap       = time.Millisecond
	radioMTU             = 244
	// Payload bytes per second when every event is full.
	radioCapacity = float64(radioPacketsPerEvent*(radioMTU-9)) / 0.030
)

type radioConn struct {
	out, in chan []byte
	done    chan struct{}
	once    *sync.Once
}

func newRadioPair(toServer, toClient radioProfile) (*radioConn, *radioConn) {
	done, once := make(chan struct{}), &sync.Once{}
	up, down := make(chan []byte, 256), make(chan []byte, 256)
	client := &radioConn{out: up, in: make(chan []byte, 256), done: done, once: once}
	server := &radioConn{out: down, in: make(chan []byte, 256), done: done, once: once}
	go runRadio(toServer, up, server.in, done)
	go runRadio(toClient, down, client.in, done)
	return client, server
}

func runRadio(profile radioProfile, queue, deliver chan []byte, done chan struct{}) {
	random := rand.New(rand.NewSource(1))
	started := time.Now()
	ticker := time.NewTicker(radioInterval)
	defer ticker.Stop()
	count := 0
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
		}
		burst := make([][]byte, 0, radioPacketsPerEvent)
		for len(burst) < radioPacketsPerEvent && len(queue) > 0 {
			burst = append(burst, <-queue)
		}
		for i := 0; i+1 < len(burst); i++ {
			if random.Float64() < profile.swap {
				burst[i], burst[i+1] = burst[i+1], burst[i]
			}
		}
		for _, packet := range burst {
			time.Sleep(radioPacketGap)
			count++
			if profile.drop != nil && profile.drop(count, time.Since(started)) {
				continue
			}
			select {
			case deliver <- packet:
			case <-done:
				return
			}
		}
	}
}

func (c *radioConn) Send(ctx context.Context, packet []byte) error {
	select {
	case c.out <- append([]byte(nil), packet...):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return io.ErrClosedPipe
	}
}

func (c *radioConn) Receive() <-chan []byte { return c.in }
func (c *radioConn) MTU() int               { return radioMTU }
func (c *radioConn) Close() error {
	c.once.Do(func() { close(c.done) })
	return nil
}

// counterStream produces and verifies a sequence whose every 8-byte word is
// unique, so lost, repeated, or misplaced bytes are all detected.
type counterStream struct{ next uint64 }

func (c *counterStream) fill(block []byte) {
	for ; len(block) >= 8; block = block[8:] {
		binary.BigEndian.PutUint64(block, c.next)
		c.next++
	}
}

func (c *counterStream) verify(block []byte) error {
	for ; len(block) >= 8; block = block[8:] {
		if binary.BigEndian.Uint64(block) != c.next {
			return errors.New("received bytes differ from the sent stream")
		}
		c.next++
	}
	return nil
}

func TestSustainedTransferRecoversFromImpairedLink(t *testing.T) {
	const (
		warmup  = 6 * time.Second // every one-off impairment happens in here
		measure = 20 * time.Second
	)
	between := func(from, to time.Duration) func(int, time.Duration) bool {
		return func(_ int, at time.Duration) bool { return at >= from && at < to }
	}
	for name, test := range map[string]struct {
		toServer, toClient radioProfile
		minimumShare       float64 // of radioCapacity
		maximumWaste       float64 // share of sent payload that was a repeat
	}{
		"clean link": {minimumShare: .95, maximumWaste: .01},
		"one lost packet": {
			toServer:     radioProfile{drop: func(n int, _ time.Duration) bool { return n == 1000 }},
			minimumShare: .95, maximumWaste: .01,
		},
		"run of lost packets": {
			toServer:     radioProfile{drop: func(n int, _ time.Duration) bool { return n >= 1000 && n < 1020 }},
			minimumShare: .95, maximumWaste: .01,
		},
		"one in a thousand lost": {
			toServer:     radioProfile{drop: func(n int, _ time.Duration) bool { return n%1000 == 0 }},
			minimumShare: .85, maximumWaste: .03,
		},
		"heavily reordered": {
			toServer:     radioProfile{swap: .3},
			minimumShare: .6, maximumWaste: .2,
		},
		"short blackout": {
			toServer:     radioProfile{drop: between(3*time.Second, 4500*time.Millisecond)},
			toClient:     radioProfile{drop: between(3*time.Second, 4500*time.Millisecond)},
			minimumShare: .9, maximumWaste: .05,
		},
		"lost acknowledgements": {
			toClient:     radioProfile{drop: func(n int, _ time.Duration) bool { return n%5 == 0 }},
			minimumShare: .9, maximumWaste: .02,
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, err := NewSession(Config{})
				if err != nil {
					t.Fatal(err)
				}
				server := NewSessionWithID(client.ID(), Config{})
				clientConn, serverConn := newRadioPair(test.toServer, test.toClient)
				bindPair(t, client, server, clientConn, serverConn)
				// Fake time stops with this function, so let sleeping goroutines
				// notice the closed link first. Deferred calls run last to first.
				defer time.Sleep(time.Second)
				defer server.Close()
				defer client.Close()

				var received atomic.Uint64
				corrupted := make(chan error, 1)
				go func() {
					var expected counterStream
					block := make([]byte, 4096)
					for {
						if _, err := io.ReadFull(server, block); err != nil {
							return
						}
						if err := expected.verify(block); err != nil {
							corrupted <- err
							return
						}
						received.Add(uint64(len(block)))
					}
				}()
				go func() {
					var source counterStream
					block := make([]byte, 4096)
					for {
						source.fill(block)
						if _, err := client.Write(block); err != nil {
							return
						}
					}
				}()

				time.Sleep(warmup)
				receivedBefore, before := received.Load(), client.TransportSnapshot()
				time.Sleep(measure)
				receivedAfter, after := received.Load(), client.TransportSnapshot()

				select {
				case err := <-corrupted:
					t.Fatal(err)
				default:
				}
				delivered := float64(receivedAfter - receivedBefore)
				sent := float64(after.DataTXBytes - before.DataTXBytes)
				share := delivered / measure.Seconds() / radioCapacity
				waste := 1 - delivered/sent
				t.Logf("goodput=%.1f%% of capacity, repeated=%.1f%%, fast-rtx=%d, rtx=%d",
					100*share, 100*waste, after.FastRetransmissions, after.Retransmissions)
				if share < test.minimumShare {
					t.Errorf("goodput = %.1f%% of capacity, want at least %.0f%%", 100*share, 100*test.minimumShare)
				}
				if waste > test.maximumWaste {
					t.Errorf("repeated payload = %.1f%%, want at most %.0f%%", 100*waste, 100*test.maximumWaste)
				}
				if after.DetachCount != 0 {
					t.Errorf("link detached %d times: %s", after.DetachCount, after.LastDetachReason)
				}
			})
		})
	}
}

// lossySender returns a session with four full packets outstanding.
func lossySender(t *testing.T, now time.Time) (*Session, *binding) {
	t.Helper()
	session := NewSessionWithID(SessionID{}, Config{})
	t.Cleanup(func() { _ = session.Close() })
	b := &binding{mtu: 20, flightPackets: initialFlightWindowPackets}
	session.txBuf = make([]byte, 44)
	session.txNext = 44
	for want := uint64(0); want < 44; want += 11 {
		requireDataAt(t, session.nextPacketLocked(b, now), want)
	}
	return session, b
}

func requireDataAt(t *testing.T, packet []byte, want uint64) {
	t.Helper()
	if len(packet) < 10 || packet[0] != packetData || binary.BigEndian.Uint64(packet[1:9]) != want {
		t.Fatalf("packet = %x, want DATA at offset %d", packet, want)
	}
}

func acknowledge(t *testing.T, s *Session, b *binding, offset uint64, now time.Time) {
	t.Helper()
	if err := s.handleAckLocked(b, offset, now); err != nil {
		t.Fatal(err)
	}
}

func TestFastRetransmitRepeatsOnlyMissingPackets(t *testing.T) {
	now := time.Now()
	s, b := lossySender(t, now)
	for range fastRetransmitACKs {
		acknowledge(t, s, b, 0, now)
	}
	requireDataAt(t, s.nextPacketLocked(b, now), 0)
	// Echoes of the same loss must not restart recovery.
	for range 10 * fastRetransmitACKs {
		acknowledge(t, s, b, 0, now)
	}
	if packet := s.nextPacketLocked(b, now); packet != nil {
		t.Fatalf("duplicate ACKs repeated data again: %x", packet)
	}
	if s.stats.fastRetransmissions != 1 {
		t.Fatalf("fast retransmissions = %d, want 1", s.stats.fastRetransmissions)
	}
	// Progress that stops inside the recovery range exposes a second gap.
	acknowledge(t, s, b, 22, now)
	requireDataAt(t, s.nextPacketLocked(b, now), 22)
	acknowledge(t, s, b, 44, now)
	if packet := s.nextPacketLocked(b, now); packet != nil {
		t.Fatalf("completed recovery repeated data: %x", packet)
	}
}

func TestRecoveryAcceleratesThroughRunOfLosses(t *testing.T) {
	now := time.Now()
	s, b := lossySender(t, now)
	// Without any ACK, each timeout repeats just the oldest packet.
	for range 3 {
		now = now.Add(retransmitInterval)
		requireDataAt(t, s.nextPacketLocked(b, now), 0)
		if packet := s.nextPacketLocked(b, now); packet != nil {
			t.Fatalf("timeout repeated more than the missing packet: %x", packet)
		}
	}
	// Only the repeated packet arrived, so its successors are missing as well.
	acknowledge(t, s, b, 11, now)
	requireDataAt(t, s.nextPacketLocked(b, now), 11)
	requireDataAt(t, s.nextPacketLocked(b, now), 22)
	if packet := s.nextPacketLocked(b, now); packet != nil {
		t.Fatalf("second round repeated more than two packets: %x", packet)
	}
	// An ACK inside the repeated run is progress, not evidence of a new gap.
	acknowledge(t, s, b, 22, now)
	if packet := s.nextPacketLocked(b, now); packet != nil {
		t.Fatalf("progress inside a run repeated data: %x", packet)
	}
	acknowledge(t, s, b, 33, now)
	requireDataAt(t, s.nextPacketLocked(b, now), 33)
	acknowledge(t, s, b, 44, now)
	if packet := s.nextPacketLocked(b, now); packet != nil {
		t.Fatalf("completed recovery repeated data: %x", packet)
	}
}

func TestRecoveryDoesNotRepeatDataSentAfterLoss(t *testing.T) {
	now := time.Now()
	s, b := lossySender(t, now)
	for range fastRetransmitACKs {
		acknowledge(t, s, b, 0, now)
	}
	requireDataAt(t, s.nextPacketLocked(b, now), 0)
	acknowledge(t, s, b, 11, now)
	acknowledge(t, s, b, 22, now)
	acknowledge(t, s, b, 33, now)
	// The range to repeat now reaches past the four packets that were
	// outstanding. Packets sent for the first time must appear only once.
	s.txBuf = append(s.txBuf, make([]byte, 33)...)
	s.txNext += 33
	seen := make(map[uint64]int)
	for packet := s.nextPacketLocked(b, now); packet != nil; packet = s.nextPacketLocked(b, now) {
		seen[binary.BigEndian.Uint64(packet[1:9])]++
	}
	for _, offset := range []uint64{44, 55, 66} {
		if seen[offset] != 1 {
			t.Errorf("new packet at offset %d was sent %d times", offset, seen[offset])
		}
	}
}

func TestRetransmitTimeoutFollowsRoundTrip(t *testing.T) {
	b := &binding{}
	if got := retransmitTimeout(b); got != retransmitInterval {
		t.Fatalf("timeout before measuring = %s", got)
	}
	for range 50 {
		updateRTT(b, 20*time.Millisecond)
	}
	if got := retransmitTimeout(b); got != minRetransmitTimeout {
		t.Fatalf("timeout on a fast link = %s, want %s", got, minRetransmitTimeout)
	}
	b.timeouts = 1
	if got := retransmitTimeout(b); got != 2*minRetransmitTimeout {
		t.Fatalf("timeout after one failure = %s", got)
	}
	b.timeouts = 1000
	if got := retransmitTimeout(b); got != retransmitInterval {
		t.Fatalf("backed-off timeout = %s, want the %s bound", got, retransmitInterval)
	}
	b.timeouts = 0
	for range 50 {
		updateRTT(b, 5*time.Second)
	}
	if got := retransmitTimeout(b); got != retransmitInterval {
		t.Fatalf("timeout on a slow link = %s, want the %s bound", got, retransmitInterval)
	}
}

func TestRetransmittedPacketsAreNotTimed(t *testing.T) {
	now := time.Now()
	s, b := lossySender(t, now)
	now = now.Add(retransmitInterval)
	requireDataAt(t, s.nextPacketLocked(b, now), 0)
	acknowledge(t, s, b, 44, now.Add(time.Millisecond))
	if b.smoothedRTT != 0 {
		t.Fatalf("ambiguous acknowledgement produced RTT %s", b.smoothedRTT)
	}
}
