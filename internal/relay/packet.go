// Package relay implements the shared WireGuard packet forwarding data plane.
package relay

import (
	"errors"
	"time"

	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/wgpacket"
)

var (
	// ErrInvalidDeadlinePolicy indicates a zero or protocol-invalid packet lifetime.
	ErrInvalidDeadlinePolicy = errors.New("invalid packet deadline policy")

	// ErrCounterExhausted indicates that a nonwrapping relay counter cannot advance.
	ErrCounterExhausted = errors.New("relay counter exhausted")

	// ErrInvalidPacket indicates inconsistent relay packet metadata.
	ErrInvalidPacket = errors.New("invalid relay packet")
)

// Clock supplies process-local monotonic timestamps in protocol microseconds.
type Clock interface {
	NowMicros() uint64
}

// DeadlinePolicy assigns bounded lifetimes to WireGuard packet classes.
type DeadlinePolicy struct {
	Control   time.Duration
	Transport time.Duration
}

// Validate verifies that both lifetimes fit the wire protocol.
func (p DeadlinePolicy) Validate() error {
	maximum := time.Duration(protocol.MaxPacketLifetimeMicros) * time.Microsecond
	if p.Control <= 0 || p.Control > maximum || p.Transport <= 0 || p.Transport > maximum {
		return ErrInvalidDeadlinePolicy
	}
	return nil
}

// Lifetime returns the configured lifetime for kind.
func (p DeadlinePolicy) Lifetime(kind wgpacket.Kind) time.Duration {
	if kind.Control() {
		return p.Control
	}
	return p.Transport
}

// Packet is one ingress-owned WireGuard packet awaiting session scheduling.
type Packet struct {
	datagram.Packet

	// queuedMicros records ingress arrival on the protocol clock. Zero leaves congestion timing uninitialized.
	queuedMicros uint64
}

// newPacket transfers ownership of packet into relay scheduling metadata.
func newPacket(packet datagram.Packet) Packet {
	return Packet{Packet: packet}
}

// Retain returns another ownership reference to p.
func (p Packet) Retain() Packet {
	p.Packet = p.Packet.Retain()
	return p
}

// Release relinquishes p's owned datagram reference and clears p.
func (p *Packet) Release() {
	p.Packet.Release()
	*p = Packet{}
}

// Validate verifies the packet classification and payload.
func (p Packet) Validate() error {
	if !p.Kind.Accepted() || len(p.Payload) > protocol.MaxPacketSize ||
		wgpacket.Classify(p.Payload) != p.Kind {
		return ErrInvalidPacket
	}
	return nil
}
