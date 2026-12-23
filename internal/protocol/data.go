package protocol

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"slices"
	"time"

	"github.com/aofei/wirehop/internal/wgpacket"
)

const (
	// maximumDataHeaderSize includes the layout byte, packet ID and millisecond deadline.
	maximumDataHeaderSize = 1 + 8 + 7

	// compactTransport marks an implicit WireGuard transport header with zero reserved bytes.
	compactTransport = 0x80

	// DeadlineResolutionMicros is the wire deadline precision. Encoding rounds up by at most one unit minus one.
	DeadlineResolutionMicros = uint64(1000)

	// MaxPacketSize is the largest UDP datagram carried by WireHop.
	MaxPacketSize = 65_535

	// CapacityProbeFrameSize is the complete encoded size of a capacity probe.
	CapacityProbeFrameSize = 4096

	// CapacityProbePaddingSize counts the opaque bytes after the zero layout byte.
	CapacityProbePaddingSize = CapacityProbeFrameSize - maximumFrameHeaderSize - 1

	// MaxPacketLifetimeMicros is the absolute wire-protocol packet lifetime limit.
	MaxPacketLifetimeMicros = uint64(5 * time.Minute / time.Microsecond)
)

// ErrInvalidDataFrame indicates malformed data-frame fields or packet length.
var ErrInvalidDataFrame = errors.New("invalid data frame")

// Data is one WireGuard datagram and its cross-lane delivery metadata, or a capacity probe with a zero ID and deadline.
type Data struct {
	PacketID uint64

	// DeadlineMicros uses the runtime clock precision and rounds up to milliseconds on the wire.
	DeadlineMicros uint64

	// Payload is the complete datagram or exactly CapacityProbePaddingSize bytes of probe padding.
	Payload []byte
}

// MarshalData returns a generic frame containing data.
func MarshalData(data Data) (Frame, error) {
	layout, err := dataLayout(data)
	if err != nil {
		return Frame{}, err
	}

	payload := make([]byte, layout.size)
	layout.encode(payload, data)
	return Frame{Type: FrameData, Payload: payload}, nil
}

// DataFrameSize validates data and returns its complete encoded wire size.
func DataFrameSize(data Data) (int, error) {
	layout, err := dataLayout(data)
	if err != nil {
		return 0, err
	}
	return FrameSize(layout.size), nil
}

// MarshalDataFrame returns one complete data-frame encoding without an intermediate payload copy.
func MarshalDataFrame(data Data) ([]byte, error) {
	return AppendDataFrame(nil, data)
}

// AppendDataFrame appends one complete data frame to destination.
func AppendDataFrame(destination []byte, data Data) ([]byte, error) {
	layout, err := dataLayout(data)
	if err != nil {
		return destination, err
	}
	size := FrameSize(layout.size)
	start := len(destination)
	destination = slices.Grow(destination, size)
	destination = destination[:start+size]
	encoded := destination[start:]
	layout.encode(encoded[size-layout.size:], data)
	putFrameHeader(encoded, layout.size, FrameData)
	return destination, nil
}

// dataEncoding keeps admission accounting and the writer on the same canonical layout.
type dataEncoding struct {
	size   int
	millis uint64
	tag    byte
}

// dataLayout selects the shortest whole-byte widths. The two-byte deadline minimum leaves at least four bytes
// of consumed metadata in which the receiver can restore the transport header.
func dataLayout(data Data) (dataEncoding, error) {
	if data.PacketID == 0 {
		if data.DeadlineMicros != 0 || len(data.Payload) != CapacityProbePaddingSize {
			return dataEncoding{}, ErrInvalidDataFrame
		}
		return dataEncoding{size: 1 + CapacityProbePaddingSize}, nil
	}
	if data.DeadlineMicros == 0 || data.DeadlineMicros > math.MaxUint64-math.MaxUint64%DeadlineResolutionMicros ||
		len(data.Payload) < wgpacket.TransportKeepaliveLength || len(data.Payload) > MaxPacketSize {
		return dataEncoding{}, ErrInvalidDataFrame
	}
	millis := (data.DeadlineMicros-1)/DeadlineResolutionMicros + 1
	idBytes := (bits.Len64(data.PacketID) + 7) / 8
	timeBytes := max(2, (bits.Len64(millis)+7)/8)
	tag := byte(timeBytes<<4 | idBytes)
	size := 1 + idBytes + timeBytes + len(data.Payload)
	if binary.LittleEndian.Uint32(data.Payload) == 4 {
		tag |= compactTransport
		size -= 4
	}
	return dataEncoding{
		size:   size,
		millis: millis,
		tag:    tag,
	}, nil
}

// encode writes the content into an exact-size destination that may overlap the source datagram.
func (layout dataEncoding) encode(payload []byte, data Data) {
	if layout.tag == 0 {
		copy(payload[1:], data.Payload)
		payload[0] = 0
		return
	}
	packet := data.Payload
	if layout.tag&compactTransport != 0 {
		packet = packet[4:]
	}
	offset := len(payload) - len(packet)
	// Full-word stores for both integers can overlap the first seven packet bytes.
	// Save them before moving the tail so overlapping input and output are safe.
	first := binary.LittleEndian.Uint64(packet)
	copy(payload[offset+8:], packet[8:])
	payload[0] = layout.tag
	binary.LittleEndian.PutUint64(payload[1:], data.PacketID)
	binary.LittleEndian.PutUint64(payload[1+int(layout.tag&15):], layout.millis)
	binary.LittleEndian.PutUint64(payload[offset:], first)
}

// ConsumeData decodes one exclusively owned Data frame. It restores an omitted transport header in place over
// the consumed metadata. The returned datagram borrows frame.Payload and the frame must not be decoded again.
func ConsumeData(frame Frame) (Data, error) {
	payload := frame.Payload
	if frame.Type != FrameData || len(payload) < wgpacket.TransportKeepaliveLength {
		return Data{}, ErrInvalidDataFrame
	}
	tag := payload[0]
	if tag == 0 {
		if len(payload) != CapacityProbePaddingSize+1 {
			return Data{}, ErrInvalidDataFrame
		}
		return Data{Payload: payload[1:]}, nil
	}
	idBytes := int(tag & 15)
	timeBytes := int(tag >> 4 & 7)
	if idBytes < 1 || idBytes > 8 || timeBytes < 2 {
		return Data{}, ErrInvalidDataFrame
	}
	// The minimum datagram length permits both word loads. Mask off bytes from the following field.
	id := binary.LittleEndian.Uint64(payload[1:]) & (uint64(1)<<(8*idBytes) - 1)
	millis := binary.LittleEndian.Uint64(payload[1+idBytes:]) & (uint64(1)<<(8*timeBytes) - 1)
	// A zero high byte is only canonical for deadlines below 256 milliseconds.
	if payload[idBytes] == 0 || timeBytes > 2 && payload[idBytes+timeBytes] == 0 ||
		millis == 0 || millis > math.MaxUint64/DeadlineResolutionMicros {
		return Data{}, ErrInvalidDataFrame
	}
	offset := 1 + idBytes + timeBytes
	if tag&compactTransport != 0 {
		offset -= 4
	}
	packet := payload[offset:]
	if len(packet) < wgpacket.TransportKeepaliveLength || len(packet) > MaxPacketSize {
		return Data{}, ErrInvalidDataFrame
	}
	if tag&compactTransport != 0 {
		binary.LittleEndian.PutUint32(packet, 4)
	} else if binary.LittleEndian.Uint32(packet) == 4 {
		return Data{}, ErrInvalidDataFrame
	}
	return Data{
		PacketID:       id,
		DeadlineMicros: millis * DeadlineResolutionMicros,
		Payload:        packet,
	}, nil
}
