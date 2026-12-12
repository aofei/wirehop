package relay

import (
	"context"
	"errors"
	"fmt"

	"github.com/aofei/wirehop/internal/carrier"
	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/protocol"
)

// IsProtocolViolation reports deterministic peer input that reconnecting the same implementation cannot repair.
func IsProtocolViolation(err error) bool {
	return errors.Is(err, protocol.ErrInvalidMagic) || errors.Is(err, protocol.ErrUnsupportedVersion) ||
		errors.Is(err, carrier.ErrInvalidWebSocketMessage) ||
		errors.Is(err, protocol.ErrInvalidServerHello) || errors.Is(err, protocol.ErrInvalidFrameType) ||
		errors.Is(err, protocol.ErrFrameTooLarge) || errors.Is(err, protocol.ErrTrailingFrameData) ||
		errors.Is(err, protocol.ErrInvalidInteger) || errors.Is(err, protocol.ErrInvalidDataFrame) ||
		errors.Is(err, protocol.ErrInvalidControlFrame) ||
		errors.Is(err, clockmap.ErrInvalidSample) || errors.Is(err, clockmap.ErrTimestampOverflow) ||
		errors.Is(err, ErrInvalidWireGuardPacket) || errors.Is(err, ErrInvalidPacketDeadline) ||
		errors.Is(err, ErrInvalidDeliveryReport) || errors.Is(err, ErrUnexpectedPong) ||
		errors.Is(err, ErrClockSyncRequired) || errors.Is(err, ErrUnexpectedFrame)
}

// queueResult normalizes queue closure caused by cancellation.
func queueResult(ctx context.Context, operation string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return fmt.Errorf("%s: %w", operation, err)
}

// adjustedRTTMicros excludes peer processing and rounds a quantized zero RTT up to one microsecond.
// It returns zero for invalid timestamp order or a processing interval longer than the exchange.
func adjustedRTTMicros(sample clockmap.Sample) uint64 {
	if sample.LocalReceiveMicros < sample.LocalSendMicros || sample.RemoteSendMicros < sample.RemoteReceiveMicros {
		return 0
	}
	roundTrip := sample.LocalReceiveMicros - sample.LocalSendMicros
	processing := sample.RemoteSendMicros - sample.RemoteReceiveMicros
	if processing > roundTrip {
		return 0
	}
	return max(1, roundTrip-processing)
}
