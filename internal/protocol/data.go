package protocol

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"time"
)

const (
	// maximumDataHeaderSize bounds the packet ID and the representable millisecond deadline.
	maximumDataHeaderSize = binary.MaxVarintLen64 + 8
	// DeadlineResolutionMicros is the wire deadline precision. Encoding rounds up by at most one unit minus one.
	DeadlineResolutionMicros = uint64(1000)
	// MaxPacketSize is the largest UDP datagram carried by WireHop.
	MaxPacketSize = 65_535
	// ProbePayloadSize is the fixed padding size used by capacity probes.
	ProbePayloadSize = 4096
	// MaxPacketLifetimeMicros is the absolute wire-protocol packet lifetime limit.
	MaxPacketLifetimeMicros = uint64(5 * time.Minute / time.Microsecond)
)

var (
	// ErrInvalidDataFrame indicates malformed data-frame fields or packet length.
	ErrInvalidDataFrame = errors.New("invalid data frame")
)

// Data is one WireGuard datagram and its cross-lane delivery metadata, or a capacity probe with a zero ID and deadline.
type Data struct {
	PacketID uint64
	// DeadlineMicros uses the runtime clock precision and rounds up to milliseconds on the wire.
	DeadlineMicros uint64
	Payload        []byte
}

// MarshalData returns a generic frame containing data.
func MarshalData(data Data) (Frame, error) {
	if err := validateData(data); err != nil {
		return Frame{}, err
	}

	millis, size := dataLayout(data)
	payload := make([]byte, size)
	encodeDataPayload(payload, data, millis)
	return Frame{Type: FrameData, Payload: payload}, nil
}

// DataFrameSize validates data and returns its complete encoded wire size.
func DataFrameSize(data Data) (int, error) {
	if err := validateData(data); err != nil {
		return 0, err
	}
	_, size := dataLayout(data)
	return FrameSize(size), nil
}

// MarshalDataFrame returns one complete data-frame encoding without an intermediate payload copy.
func MarshalDataFrame(data Data) ([]byte, error) {
	return AppendDataFrame(nil, data)
}

// AppendDataFrame appends one complete data frame to destination.
func AppendDataFrame(destination []byte, data Data) ([]byte, error) {
	if err := validateData(data); err != nil {
		return destination, err
	}
	millis, contentSize := dataLayout(data)
	size := FrameSize(contentSize)
	start := len(destination)
	destination = slices.Grow(destination, size)
	destination = destination[:start+size]
	encoded := destination[start:]
	headerSize := size - contentSize
	encodeDataPayload(encoded[headerSize:], data, millis)
	putFrameHeader(encoded, contentSize, FrameData)
	return destination, nil
}

// validateData verifies all data-frame metadata and packet bounds.
func validateData(data Data) error {
	if data.PacketID == 0 {
		if data.DeadlineMicros != 0 || len(data.Payload) != ProbePayloadSize {
			return ErrInvalidDataFrame
		}
		return nil
	}
	if data.DeadlineMicros == 0 ||
		data.DeadlineMicros > math.MaxUint64-math.MaxUint64%DeadlineResolutionMicros || len(data.Payload) > MaxPacketSize {
		return ErrInvalidDataFrame
	}
	return nil
}

// dataLayout rounds the deadline up without overflow and sizes the validated Data payload.
func dataLayout(data Data) (millis uint64, size int) {
	micros := data.DeadlineMicros
	millis = micros/DeadlineResolutionMicros + min(micros%DeadlineResolutionMicros, 1)
	return millis, uvarintSize(data.PacketID) + uvarintSize(millis) + len(data.Payload)
}

// encodeDataPayload writes data into a validated payload-sized destination.
func encodeDataPayload(payload []byte, data Data, millis uint64) {
	// Move the datagram first in case its source overlaps the metadata.
	copy(payload[len(payload)-len(data.Payload):], data.Payload)
	offset := binary.PutUvarint(payload, data.PacketID)
	binary.PutUvarint(payload[offset:], millis)
}

// ParseData parses and validates one generic data frame.
func ParseData(frame Frame) (Data, error) {
	if frame.Type != FrameData {
		return Data{}, ErrInvalidDataFrame
	}
	id, n, err := parseUvarint(frame.Payload)
	if err != nil {
		return Data{}, ErrInvalidDataFrame
	}
	millis, m, err := parseUvarint(frame.Payload[n:])
	if err != nil || millis > math.MaxUint64/DeadlineResolutionMicros {
		return Data{}, ErrInvalidDataFrame
	}
	data := Data{
		PacketID:       id,
		DeadlineMicros: millis * DeadlineResolutionMicros,
		Payload:        frame.Payload[n+m:],
	}
	if err := validateData(data); err != nil {
		return Data{}, err
	}
	return data, nil
}
