// Package protocol implements the versioned WireHop wire protocol.
package protocol

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"slices"
)

const (
	// Version is the current WireHop wire protocol version.
	Version uint16 = 1

	// maximumFrameHeaderSize bounds the packed type and content length through MaxFrameContentSize.
	maximumFrameHeaderSize = 3

	// MaxFrameContentSize is the largest valid type-specific frame content.
	MaxFrameContentSize = maximumDataHeaderSize + MaxPacketSize

	// MaxEncodedFrameSize is the largest valid frame including its common header.
	MaxEncodedFrameSize = maximumFrameHeaderSize + MaxFrameContentSize
)

var (
	// ErrInvalidFrameType indicates an unknown or unset frame type.
	ErrInvalidFrameType = errors.New("invalid frame type")

	// ErrFrameTooLarge indicates content above the limit for its frame type.
	ErrFrameTooLarge = errors.New("frame too large")

	// ErrTrailingFrameData indicates bytes remaining after a complete frame sequence.
	ErrTrailingFrameData = errors.New("trailing frame data")
)

// FrameType identifies one data-plane or control-plane frame. IDs group related messages and do not imply ordering or
// priority.
type FrameType uint8

const (
	// FrameClockSync completes the initial clock mapping for one lane generation.
	FrameClockSync FrameType = 1

	// FrameData carries one WireGuard UDP datagram or a capacity probe.
	FrameData FrameType = 2

	// FrameLaneProgress reports cumulative parsing progress for one lane generation.
	FrameLaneProgress FrameType = 3

	// FramePing requests a lane timing response.
	FramePing FrameType = 4

	// FramePong responds to a lane timing request.
	FramePong FrameType = 5

	// FrameRTTCalibration coordinates a bounded RTT calibration on the carrying generation.
	FrameRTTCalibration FrameType = 6

	// FrameAbandonLane requests abandonment of a specific lane generation.
	FrameAbandonLane FrameType = 7

	// FrameCloseSession explicitly closes the session.
	FrameCloseSession FrameType = 8

	// FrameError reports an in-session protocol or policy error.
	FrameError FrameType = 9
)

// frameContentLimits bounds payload storage before a reader waits for the body. Each control integer takes at most
// ten bytes. The error code, class, and scope each fit in one byte.
var frameContentLimits = [...]int{
	FrameClockSync:      2 * binary.MaxVarintLen64,
	FrameData:           MaxFrameContentSize,
	FrameLaneProgress:   5 * binary.MaxVarintLen64,
	FramePing:           binary.MaxVarintLen64,
	FramePong:           3 * binary.MaxVarintLen64,
	FrameRTTCalibration: MaxRTTCalibrationContentSize,
	FrameAbandonLane:    2 * binary.MaxVarintLen64,
	FrameCloseSession:   1,
	FrameError:          3 + 2*binary.MaxVarintLen64 + MaxDiagnosticSize,
}

// Valid reports whether the frame type is defined by this protocol version.
func (t FrameType) Valid() bool {
	return t >= FrameClockSync && int(t) < len(frameContentLimits)
}

// validateSize checks the frame type and its storage limit. Payload parsers validate required fields and their values.
func (t FrameType) validateSize(size int) error {
	if !t.Valid() {
		return ErrInvalidFrameType
	}
	if size > frameContentLimits[t] {
		return ErrFrameTooLarge
	}
	return nil
}

// Frame is one decoded WireHop frame. The decoder determines the payload lifetime. Treat the payload as
// read-only except when passing an exclusively owned Data frame to [ConsumeData].
type Frame struct {
	Type    FrameType
	Payload []byte
}

// MarshalFrame returns the typed and length-prefixed binary encoding of frame.
func MarshalFrame(frame Frame) ([]byte, error) {
	return AppendFrame(nil, frame)
}

// AppendFrame appends the typed and length-prefixed binary encoding of frame to destination.
func AppendFrame(destination []byte, frame Frame) ([]byte, error) {
	if err := frame.Type.validateSize(len(frame.Payload)); err != nil {
		return destination, err
	}

	offset := len(destination)
	size := FrameSize(len(frame.Payload))
	destination = slices.Grow(destination, size)
	destination = destination[:offset+size]
	headerSize := size - len(frame.Payload)
	copy(destination[offset+headerSize:], frame.Payload)
	putFrameHeader(destination[offset:], len(frame.Payload), frame.Type)
	return destination, nil
}

// FrameSize returns the complete canonical encoded size for a validated frame-content length.
func FrameSize(contentSize int) int {
	if contentSize < 2048 {
		return 2 + contentSize
	}
	return 3 + contentSize
}

// putFrameHeader writes the canonical two- or three-byte envelope for validated content.
func putFrameHeader(destination []byte, contentSize int, frameType FrameType) {
	header := uint32(contentSize)<<4 | uint32(frameType)
	if contentSize < 2048 {
		binary.LittleEndian.PutUint16(destination, uint16(header))
		return
	}
	binary.LittleEndian.PutUint16(destination, uint16(header)|0x8000)
	destination[2] = byte(header >> 15)
}

// ReadFrame reads one complete frame into independent storage.
func ReadFrame(reader io.Reader) (Frame, error) {
	var header [maximumFrameHeaderSize]byte
	if _, err := io.ReadFull(reader, header[:2]); err != nil {
		return Frame{}, err
	}
	if header[1]&0x80 != 0 {
		if _, err := io.ReadFull(reader, header[2:]); err != nil {
			return Frame{}, frameContentError(err)
		}
	}
	length, _, err := frameHeader(header[:])
	if err != nil {
		return Frame{}, err
	}
	return readContent(reader, FrameType(header[0]&0x0f), length)
}

// ReadBufferedFrame waits for one frame. Its payload borrows the reader's buffer until the next refill or reset
// unless the payload exceeds the buffer size.
func ReadBufferedFrame(reader *bufio.Reader) (Frame, error) {
	header, err := reader.Peek(2)
	if err == nil && header[1]&0x80 != 0 {
		header, err = reader.Peek(3)
	}
	if err != nil {
		if len(header) > 0 {
			err = frameContentError(err)
		}
		return Frame{}, err
	}
	length, width, err := frameHeader(header)
	if err != nil {
		return Frame{}, err
	}
	frameType := FrameType(header[0] & 0x0f)
	if width+length > reader.Size() {
		reader.Discard(width)
		if length > reader.Size() {
			return readContent(reader, frameType, length)
		}
		width = 0
	}
	encoded, err := reader.Peek(width + length)
	if err != nil {
		return Frame{}, frameContentError(err)
	}
	reader.Discard(len(encoded))
	return Frame{Type: frameType, Payload: encoded[width:]}, nil
}

// readContent reads a validated frame body into independent storage.
func readContent(reader io.Reader, frameType FrameType, length int) (Frame, error) {
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return Frame{}, frameContentError(err)
	}
	return Frame{Type: frameType, Payload: payload}, nil
}

// frameContentError distinguishes a truncated frame from EOF between frames.
func frameContentError(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// ReadBufferedFrames borrows a complete prefix of up to len(frames) frames without refilling reader. Payloads remain
// valid until reader is refilled or reset. An incomplete tail stays buffered. An invalid header also stays buffered
// and returns an error alongside any preceding frames.
func ReadBufferedFrames(reader *bufio.Reader, frames []Frame) (int, error) {
	buffered := reader.Buffered()
	if buffered < 2 || len(frames) == 0 {
		return 0, nil
	}
	encoded, err := reader.Peek(buffered)
	if err != nil {
		return 0, err
	}
	count := 0
	for count < len(frames) && len(encoded) >= 2 {
		// The complete short header is already buffered. Only extended lengths need another byte.
		header := binary.LittleEndian.Uint16(encoded)
		frameType := FrameType(header & 0x0f)
		contentLength, headerSize := int(header>>4), 2
		if header&0x8000 == 0 {
			err = frameType.validateSize(contentLength)
		} else {
			contentLength, headerSize, err = frameHeader(encoded)
		}
		if err != nil {
			if err == ErrTrailingFrameData {
				err = nil
			}
			break
		}
		size := headerSize + contentLength
		if len(encoded) < size {
			break
		}
		frames[count] = Frame{Type: frameType, Payload: encoded[headerSize:size]}
		count++
		encoded = encoded[size:]
	}
	reader.Discard(buffered - len(encoded))
	return count, err
}

// ParseFrames parses complete frames whose payloads alias message.
func ParseFrames(message []byte) ([]Frame, error) {
	var frames []Frame
	for len(message) > 0 {
		contentLength, headerSize, err := frameHeader(message)
		if err != nil {
			return nil, err
		}
		encodedLength := headerSize + contentLength
		if encodedLength > len(message) {
			return nil, ErrTrailingFrameData
		}
		frames = append(frames, Frame{Type: FrameType(message[0] & 0x0f), Payload: message[headerSize:encodedLength]})
		message = message[encodedLength:]
	}
	return frames, nil
}

// frameHeader validates one bounded header and returns its content length and header size.
func frameHeader(message []byte) (int, int, error) {
	if len(message) < 2 {
		return 0, 0, ErrTrailingFrameData
	}
	header := uint32(binary.LittleEndian.Uint16(message))
	width := 2
	if header&0x8000 != 0 {
		if len(message) < 3 {
			return 0, 0, ErrTrailingFrameData
		}
		if message[2] == 0 {
			return 0, 0, ErrInvalidInteger
		}
		header = header&0x7fff | uint32(message[2])<<15
		width = 3
	}
	contentLength := int(header >> 4)
	if err := FrameType(header & 0x0f).validateSize(contentLength); err != nil {
		return 0, 0, err
	}
	return contentLength, width, nil
}
