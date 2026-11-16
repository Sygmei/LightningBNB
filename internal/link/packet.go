package link

import "context"

// PacketConn is the small message-oriented transport supplied by the BLE GATT
// adapter. Implementations serialize Send calls and must honor their context
// while waiting for the write path.
// Transports may additionally implement DroppedPackets() uint64 to expose
// cumulative local receive-queue drops for the lifetime of that binding.
type PacketConn interface {
	Send(context.Context, []byte) error
	Receive() <-chan []byte
	MTU() int
	Close() error
}
