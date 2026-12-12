package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/dedup"
	"github.com/aofei/wirehop/internal/protocol"
)

var (
	// ErrInvalidReceiver indicates missing endpoint, clock, or deduplication configuration.
	ErrInvalidReceiver = errors.New("invalid relay receiver")
	// ErrInvalidPacketDeadline indicates a deadline that cannot describe bounded in-flight work.
	ErrInvalidPacketDeadline = errors.New("invalid packet deadline")
	// ErrEndpointFailure indicates that a relay UDP endpoint could not be created, read, or written.
	ErrEndpointFailure = errors.New("relay UDP endpoint failure")
	// ErrStaleClockSample indicates timing uncertainty too large for useful packet freshness.
	ErrStaleClockSample = errors.New("clock sample is too uncertain")
)

// maximumClockUncertainty bounds the expiry slack admitted by a timing sample.
const maximumClockUncertainty = defaultPingTimeout / 2

// ClockMappingUsable reports whether mapping has bounded uncertainty suitable for packet deadline enforcement.
func ClockMappingUsable(mapping clockmap.Mapping) bool {
	return mapping.UncertaintyMicros <= uint64(maximumClockUncertainty/time.Microsecond)
}

// ReceiverConfig defines session-shared inbound delivery state.
type ReceiverConfig struct {
	Endpoint          datagram.Endpoint
	Clock             Clock
	ClockMapping      clockmap.Mapping
	DeduplicationSize int
	UDPWriteTimeout   time.Duration
}

// Receiver deduplicates and delivers one session direction across all lanes. The UDP write slot owns deduplication
// and delivery scratch storage, while mappingMu protects clock updates and snapshots.
type Receiver struct {
	endpoint        datagram.Endpoint
	clock           Clock
	udpWriteTimeout time.Duration
	writeSlot       chan struct{}
	mappingMu       sync.Mutex
	mapping         clockmap.Mapping
	deduplication   *dedup.Window
	payloads        [datagram.MaximumBatchSize][]byte
	packetIDs       [datagram.MaximumBatchSize]uint64
	deadlines       [datagram.MaximumBatchSize]uint64
}

// NewReceiver validates config and returns session-shared inbound state.
func NewReceiver(config ReceiverConfig) (*Receiver, error) {
	if config.Endpoint == nil || config.Clock == nil || config.DeduplicationSize <= 0 {
		return nil, ErrInvalidReceiver
	}
	if config.UDPWriteTimeout == 0 {
		config.UDPWriteTimeout = defaultUDPWriteTimeout
	}
	if config.UDPWriteTimeout <= 0 {
		return nil, ErrInvalidReceiver
	}
	window, err := dedup.NewWindow(config.DeduplicationSize)
	if err != nil {
		return nil, err
	}
	return &Receiver{
		endpoint: config.Endpoint, clock: config.Clock, udpWriteTimeout: config.UDPWriteTimeout,
		writeSlot: make(chan struct{}, 1), mapping: config.ClockMapping,
		deduplication: window,
	}, nil
}

// UpdateClock installs a fresh authenticated sample with bounded uncertainty. Older low-delay samples are not preferred
// indefinitely because the peer clocks can drift between samples.
func (r *Receiver) UpdateClock(mapping clockmap.Mapping) {
	if !ClockMappingUsable(mapping) {
		return
	}
	r.mappingMu.Lock()
	defer r.mappingMu.Unlock()
	r.mapping = mapping
}

// ValidateDeadline verifies that deadline maps into the receiver clock and respects the protocol lifetime bound.
func (r *Receiver) ValidateDeadline(deadlineMicros uint64) error {
	r.mappingMu.Lock()
	defer r.mappingMu.Unlock()
	_, err := deadlineStatus(r.mapping, r.clock.NowMicros(), deadlineMicros)
	return err
}

// ValidateDeadlines checks the batch against one mapping and clock sample.
// Adjacent packets often share a millisecond deadline.
func (r *Receiver) ValidateDeadlines(data []protocol.Data) error {
	r.mappingMu.Lock()
	defer r.mappingMu.Unlock()
	nowMicros := r.clock.NowMicros()
	for index := range data {
		deadlineMicros := data[index].DeadlineMicros
		if index > 0 && deadlineMicros == data[index-1].DeadlineMicros {
			continue
		}
		if _, err := deadlineStatus(r.mapping, nowMicros, deadlineMicros); err != nil {
			return err
		}
	}
	return nil
}

// Deliver deduplicates, deadline-checks, and writes one validated packet to UDP.
func (r *Receiver) Deliver(ctx context.Context, data protocol.Data) error {
	if err := r.ValidateDeadline(data.DeadlineMicros); err != nil {
		return err
	}
	return r.deliver(ctx, data)
}

// deliver deduplicates and writes data whose deadline was already validated before parse acknowledgement.
func (r *Receiver) deliver(ctx context.Context, data protocol.Data) error {
	var batch [1]protocol.Data
	batch[0] = data
	return r.deliverBatch(ctx, batch[:])
}

// deliverBatch deduplicates and writes data whose deadlines were validated before parse acknowledgement.
func (r *Receiver) deliverBatch(ctx context.Context, data []protocol.Data) error {
	err := r.writeBatch(ctx, data)
	if errors.Is(err, datagram.ErrNoLocalPeer) || errors.Is(err, datagram.ErrDatagramDropped) {
		return nil
	}
	return err
}

// writeBatch serializes and groups packets already validated before parse acknowledgement.
// Unique packets receive a fresh deadline check immediately before each UDP submission.
func (r *Receiver) writeBatch(ctx context.Context, data []protocol.Data) error {
	if len(data) == 0 {
		return nil
	}
	if len(data) > datagram.MaximumBatchSize {
		return ErrInvalidReceiver
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case r.writeSlot <- struct{}{}:
	}
	// Bound cleanup to the largest used prefix across all packet runs.
	buffered := 0
	defer func() {
		clear(r.payloads[:buffered])
		clear(r.packetIDs[:buffered])
		clear(r.deadlines[:buffered])
		<-r.writeSlot
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mappingMu.Lock()
	mapping := r.mapping
	r.mappingMu.Unlock()
	var writeDeadline time.Time
	var checkedAt uint64
	for dataOffset := 0; dataOffset < len(data); {
		accepted := 0
		for dataOffset < len(data) {
			packet := data[dataOffset]
			if r.deduplication.Classify(packet.PacketID) != dedup.New {
				dataOffset++
				continue
			}
			if checkedAt != 0 {
				// A packet expired at an earlier check cannot become fresh under this mapping.
				_, latestDeadline, err := mapping.DeadlineBounds(packet.DeadlineMicros)
				if err == nil && latestDeadline <= checkedAt {
					dataOffset++
					continue
				}
			}
			if accepted > 0 && packet.PacketID <= r.packetIDs[accepted-1] {
				break
			}
			r.payloads[accepted] = packet.Payload
			r.packetIDs[accepted] = packet.PacketID
			r.deadlines[accepted] = packet.DeadlineMicros
			accepted++
			dataOffset++
		}
		buffered = max(buffered, accepted)
		if accepted == 0 {
			continue
		}
		var err error
		checkedAt, err = r.writeAcceptedBatch(ctx, r.payloads[:accepted], r.packetIDs[:accepted], r.deadlines[:accepted], mapping, &writeDeadline)
		if err != nil {
			return err
		}
	}
	return nil
}

// writeAcceptedBatch writes one increasing PacketID run, records its successful packets, and returns the last expiry
// check time. Later runs can discard packets already expired under the same clock mapping.
func (r *Receiver) writeAcceptedBatch(ctx context.Context, payloads [][]byte, packetIDs, deadlines []uint64,
	mapping clockmap.Mapping, writeDeadline *time.Time) (uint64, error) {
	var parentDeadline time.Time
	var hasParentDeadline bool
	if writeDeadline.IsZero() {
		// Resolve the caller's deadline before sampling packet freshness.
		parentDeadline, hasParentDeadline = ctx.Deadline()
	}
	offset := 0
	var nowMicros uint64
	for offset < len(payloads) {
		nowMicros = r.clock.NowMicros()
		end := offset
		var expired bool
		for index := offset; index < len(payloads); index++ {
			if index == offset || deadlines[index] != deadlines[index-1] {
				var err error
				expired, err = deadlineStatus(mapping, nowMicros, deadlines[index])
				if err != nil {
					return nowMicros, err
				}
			}
			if expired {
				continue
			}
			if end != index {
				payloads[end] = payloads[index]
				packetIDs[end] = packetIDs[index]
				deadlines[end] = deadlines[index]
			}
			end++
		}
		payloads = payloads[:end]
		packetIDs = packetIDs[:end]
		deadlines = deadlines[:end]
		if offset == end {
			break
		}
		if writeDeadline.IsZero() {
			*writeDeadline = time.Now().Add(r.udpWriteTimeout)
			if hasParentDeadline && parentDeadline.Before(*writeDeadline) {
				*writeDeadline = parentDeadline
			}
		}
		written, err := datagram.WriteBatch(ctx, r.endpoint, payloads[offset:], *writeDeadline)
		if written > 0 {
			for _, packetID := range packetIDs[offset : offset+written] {
				r.deduplication.Observe(packetID)
			}
			offset += written
		}
		if err == nil {
			if written == 0 {
				return nowMicros, fmt.Errorf("%w: %w", ErrEndpointFailure, io.ErrNoProgress)
			}
			continue
		}
		if errors.Is(err, datagram.ErrNoLocalPeer) {
			return nowMicros, err
		}
		if errors.Is(err, datagram.ErrDatagramDropped) {
			offset++
			continue
		}
		return nowMicros, fmt.Errorf("%w: %w", ErrEndpointFailure, err)
	}
	return nowMicros, nil
}

// deadlineStatus validates one sender deadline and reports conservative receiver-side expiry.
func deadlineStatus(mapping clockmap.Mapping, receiverNowMicros, senderDeadlineMicros uint64) (bool, error) {
	earliestDeadline, latestDeadline, err := mapping.DeadlineBounds(senderDeadlineMicros)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrInvalidPacketDeadline, err)
	}
	if earliestDeadline > receiverNowMicros &&
		earliestDeadline-receiverNowMicros > protocol.MaxPacketLifetimeMicros+protocol.DeadlineResolutionMicros-1 {
		return false, ErrInvalidPacketDeadline
	}
	return receiverNowMicros >= latestDeadline, nil
}
