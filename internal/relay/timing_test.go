package relay

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/monotime"
	"github.com/aofei/wirehop/internal/packetqueue"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/retention"
	"github.com/aofei/wirehop/internal/wgpacket"
)

type timingClock struct {
	now atomic.Uint64
}

type deadlineHookContext struct {
	context.Context
	beforeDeadline func()
}

func (c deadlineHookContext) Deadline() (time.Time, bool) {
	c.beforeDeadline()
	return c.Context.Deadline()
}

type ingressBatchEndpoint struct {
	*testEndpoint
	packets []datagram.Packet
}

func (e *ingressBatchEndpoint) ReadBatch(_ context.Context, packets []datagram.Packet) (int, error) {
	return copy(packets, e.packets), io.EOF
}

func TestIngressDeadlineRepresentation(t *testing.T) {
	const maximum = uint64(math.MaxUint64) - math.MaxUint64%protocol.DeadlineResolutionMicros
	for _, tt := range []struct {
		name    string
		now     uint64
		kinds   []wgpacket.Kind
		wantErr error
	}{
		{name: "LastRepresentable", now: maximum - 1, kinds: []wgpacket.Kind{wgpacket.HandshakeInitiation}, wantErr: io.EOF},
		{name: "RoundingOverflow", now: maximum, kinds: []wgpacket.Kind{wgpacket.HandshakeInitiation}, wantErr: ErrCounterExhausted},
		{name: "UnsignedOverflow", now: math.MaxUint64, kinds: []wgpacket.Kind{wgpacket.HandshakeInitiation}, wantErr: ErrCounterExhausted},
		{name: "BatchPrefix", now: maximum - 1, kinds: []wgpacket.Kind{wgpacket.HandshakeInitiation, wgpacket.TransportData, wgpacket.TransportData}, wantErr: ErrCounterExhausted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			endpoint := &ingressBatchEndpoint{testEndpoint: newTestEndpoint()}
			for _, kind := range tt.kinds {
				endpoint.packets = append(endpoint.packets, datagram.Packet{Kind: kind, Payload: relayWireGuardPacket(kind)})
			}
			clock := &testClock{now: tt.now}
			queue, err := packetqueue.NewWithClock[Packet](packetqueue.Limits{Packets: 4, Bytes: 1024}, func() time.Time {
				return monotime.Time(clock.now)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer queue.Close()
			ingress, err := NewIngress(endpoint, queue, clock, DeadlinePolicy{Control: time.Microsecond, Transport: 2 * time.Microsecond})
			if err != nil {
				t.Fatal(err)
			}
			if err := ingress.Run(t.Context()); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Run() = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == ErrCounterExhausted {
				if queue.Len() != 0 {
					t.Fatal("unrepresentable deadline admitted a partial batch")
				}
				return
			}
			var item packetqueue.Item[Packet]
			if err := queue.TryPop(&item, queue.Now()); err != nil {
				t.Fatal(err)
			}
			defer item.Release()
			data := protocol.Data{
				PacketID:       1,
				DeadlineMicros: uint64(item.Deadline.UnixMicro()),
				Payload:        item.Value.Payload,
			}
			frame, err := protocol.MarshalData(data)
			if err != nil {
				t.Fatalf("admitted deadline cannot be encoded: %v", err)
			}
			parsed, err := protocol.ConsumeData(frame)
			if err != nil || parsed.DeadlineMicros != maximum || !item.Deadline.Equal(monotime.Time(maximum)) {
				t.Fatalf("deadline round trip = %d, %v", parsed.DeadlineMicros, err)
			}
		})
	}
}

func (c *timingClock) NowMicros() uint64 {
	return c.now.Load()
}

func TestReceiverUpdateClock(t *testing.T) {
	clock := &timingClock{}
	clock.now.Store(1000)
	receiver, err := NewReceiver(ReceiverConfig{
		Endpoint:          newTestEndpoint(),
		Clock:             clock,
		DeduplicationSize: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	precise := clockmap.Mapping{OffsetMicros: 100, UncertaintyMicros: 100}
	receiver.UpdateClock(precise)
	for _, tt := range []struct {
		name    string
		mapping clockmap.Mapping
		want    clockmap.Mapping
	}{
		{name: "LateSample", mapping: clockmap.Mapping{UncertaintyMicros: 60_000_000}, want: precise},
		{
			name:    "LessPreciseFreshSample",
			mapping: clockmap.Mapping{UncertaintyMicros: 200},
			want:    clockmap.Mapping{UncertaintyMicros: 200},
		},
		{
			name:    "MaximumUncertainty",
			mapping: clockmap.Mapping{UncertaintyMicros: 5_000_000},
			want:    clockmap.Mapping{UncertaintyMicros: 5_000_000},
		},
		{name: "ExcessUncertainty", mapping: clockmap.Mapping{UncertaintyMicros: 5_000_001}, want: precise},
		{
			name:    "MorePreciseSample",
			mapping: clockmap.Mapping{UncertaintyMicros: 50},
			want:    clockmap.Mapping{UncertaintyMicros: 50},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			receiver.UpdateClock(precise)
			receiver.UpdateClock(tt.mapping)
			if receiver.mapping != tt.want {
				t.Fatalf("mapping = %+v, want %+v", receiver.mapping, tt.want)
			}
		})
	}
}

type expiringBatchEndpoint struct {
	*testEndpoint
	clock   *timingClock
	partial bool
	dropped bool
	calls   int
}

func (e *expiringBatchEndpoint) WriteBatch(_ context.Context, payloads [][]byte, _ time.Time) (int, error) {
	e.calls++
	e.clock.now.Store(2_000_000)
	if e.dropped {
		return 1, datagram.ErrDatagramDropped
	}
	if e.partial {
		return 1, nil
	}
	return len(payloads), nil
}

type steppedDeadlineEndpoint struct {
	*testEndpoint
	clock        *timingClock
	deadlines    []time.Time
	dropFirst    bool
	timeoutFirst bool
}

func (e *steppedDeadlineEndpoint) WriteBatch(ctx context.Context, payloads [][]byte, deadline time.Time) (int, error) {
	e.deadlines = append(e.deadlines, deadline)
	time.Sleep(10 * time.Millisecond)
	e.clock.now.Add(10_000)
	if e.timeoutFirst {
		e.timeoutFirst = false
		if err := e.testEndpoint.Write(ctx, payloads[0], deadline); err != nil {
			return 0, err
		}
		remaining := time.Until(deadline)
		time.Sleep(remaining)
		e.clock.now.Add(uint64(remaining / time.Microsecond))
		return 1, os.ErrDeadlineExceeded
	}
	written := len(payloads)
	var writeError error
	if e.dropFirst {
		e.dropFirst = false
		written = 1
		writeError = datagram.ErrDatagramDropped
	}
	for index, payload := range payloads[:written] {
		if err := e.testEndpoint.Write(ctx, payload, deadline); err != nil {
			return index, err
		}
	}
	return written, writeError
}

func TestReceiverWriteBatchOperationDeadline(t *testing.T) {
	for _, tt := range []struct {
		name         string
		ids          []uint64
		dropFirst    bool
		timeoutFirst bool
		parent       bool
		calls        int
		nextID       uint64
	}{
		{name: "IncreasingRuns", ids: []uint64{3, 2, 1}, calls: 3, nextID: 4},
		{name: "PartialDrop", ids: []uint64{1, 2, 3, 4}, dropFirst: true, calls: 2, nextID: 2},
		{name: "ParentLimitedRuns", ids: []uint64{3, 2, 1}, parent: true, calls: 3, nextID: 4},
		{name: "ParentLimitedPartialDrop", ids: []uint64{1, 2, 3, 4}, dropFirst: true, parent: true, calls: 2, nextID: 2},
		{name: "TimeoutAfterPrefix", ids: []uint64{1, 2, 3}, timeoutFirst: true, calls: 1, nextID: 2},
		{name: "ParentTimeoutAfterPrefix", ids: []uint64{1, 2, 3}, timeoutFirst: true, parent: true, calls: 1, nextID: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock := &timingClock{}
				clock.now.Store(1000)
				endpoint := &steppedDeadlineEndpoint{
					testEndpoint: newTestEndpoint(),
					clock:        clock,
					dropFirst:    tt.dropFirst,
					timeoutFirst: tt.timeoutFirst,
				}
				receiver, err := NewReceiver(ReceiverConfig{
					Endpoint:          endpoint,
					Clock:             clock,
					DeduplicationSize: 64,
					UDPWriteTimeout:   100 * time.Millisecond,
				})
				if err != nil {
					t.Fatal(err)
				}
				ctx := t.Context()
				began := time.Now()
				expectedDeadline := began.Add(100 * time.Millisecond)
				if tt.parent {
					var cancel context.CancelFunc
					expectedDeadline = began.Add(50 * time.Millisecond)
					ctx, cancel = context.WithDeadline(ctx, expectedDeadline)
					defer cancel()
				}
				var data []protocol.Data
				for _, id := range tt.ids {
					data = append(data, protocol.Data{
						PacketID:       id,
						DeadlineMicros: 1_000_000,
						Payload:        relayWireGuardPacket(wgpacket.TransportData),
					})
				}
				err = receiver.deliverBatch(ctx, data)
				if tt.timeoutFirst {
					if !errors.Is(err, ErrEndpointFailure) || !errors.Is(err, os.ErrDeadlineExceeded) ||
						receiver.deduplication.Highest() != tt.ids[0] {
						t.Fatalf("timeout lost its cause or committed an unwritten suffix: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				if len(endpoint.deadlines) != tt.calls || len(receiver.writeSlot) != 0 {
					t.Fatal("split delivery changed the number of submissions or retained the write slot")
				}
				for index, deadline := range endpoint.deadlines {
					if !deadline.Equal(expectedDeadline) {
						t.Fatalf("submission %d deadline = %v, want fixed deadline %v", index, deadline, expectedDeadline)
					}
				}
				nextDeadline := time.Now().Add(100 * time.Millisecond)
				if tt.timeoutFirst {
					ctx = t.Context()
				} else if tt.parent {
					nextDeadline = expectedDeadline
				}
				if err := receiver.deliverOne(ctx, protocol.Data{
					PacketID:       tt.nextID,
					DeadlineMicros: 1_000_000,
					Payload:        relayWireGuardPacket(wgpacket.TransportData),
				}); err != nil {
					t.Fatal(err)
				}
				if len(endpoint.deadlines) != tt.calls+1 || !endpoint.deadlines[tt.calls].Equal(nextDeadline) ||
					len(receiver.writeSlot) != 0 {
					t.Fatal("later delivery inherited an old operation limit or changed its parent limit")
				}
			})
		})
	}
}

func TestReceiverDeliverAfterDeadlinePreparation(t *testing.T) {
	for _, tt := range []struct {
		name        string
		deadline    uint64
		uncertainty uint64
		writes      int
	}{
		{name: "ExpiresDuringPreparation", deadline: 1_000_000},
		{name: "ExpiresAtPreparationBoundary", deadline: 2_000_000},
		{name: "RemainsLive", deadline: 2_001_000, writes: 1},
		{name: "UncertaintyGrace", deadline: 2_000_000, uncertainty: 1000, writes: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := &timingClock{}
			clock.now.Store(1000)
			endpoint := newTestEndpoint()
			receiver, err := NewReceiver(ReceiverConfig{
				Endpoint:          endpoint,
				Clock:             clock,
				ClockMapping:      clockmap.Mapping{UncertaintyMicros: tt.uncertainty},
				DeduplicationSize: 64,
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx := deadlineHookContext{
				Context:        t.Context(),
				beforeDeadline: func() { clock.now.Store(2_000_000) },
			}
			data := protocol.Data{
				PacketID:       1,
				DeadlineMicros: tt.deadline,
				Payload:        relayWireGuardPacket(wgpacket.TransportData),
			}
			if err := receiver.deliverOne(ctx, data); err != nil {
				t.Fatal(err)
			}
			if len(endpoint.writes) != tt.writes || receiver.deduplication.Highest() != uint64(tt.writes) ||
				len(receiver.writeSlot) != 0 {
				t.Fatalf("deadline preparation: writes/committed/slots = %d/%d/%d, want %d/%d/0",
					len(endpoint.writes), receiver.deduplication.Highest(), len(receiver.writeSlot), tt.writes, tt.writes)
			}
			data.DeadlineMicros = 3_000_000
			if err := receiver.deliverOne(t.Context(), data); err != nil {
				t.Fatal(err)
			}
			if len(endpoint.writes) != 1 || receiver.deduplication.Highest() != 1 || len(receiver.writeSlot) != 0 {
				t.Fatal("expiry during deadline preparation changed subsequent delivery")
			}
		})
	}
}

func TestReceiverWriteBatchExpiry(t *testing.T) {
	for _, tt := range []struct {
		name    string
		now     uint64
		ids     []uint64
		partial bool
		dropped bool
	}{
		{name: "NewRun", now: 1000, ids: []uint64{5, 3}},
		{name: "NewRunZeroClock", ids: []uint64{5, 3}},
		{name: "RetryAfterPartialWrite", now: 1000, ids: []uint64{1, 2, 3}, partial: true},
		{name: "RetryAfterPartialWriteZeroClock", ids: []uint64{1, 2, 3}, partial: true},
		{name: "RetryAfterPartialDrop", now: 1000, ids: []uint64{1, 2, 3}, dropped: true},
		{name: "RetryAfterPartialDropZeroClock", ids: []uint64{1, 2, 3}, dropped: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := &timingClock{}
			clock.now.Store(tt.now)
			endpoint := &expiringBatchEndpoint{
				testEndpoint: newTestEndpoint(),
				clock:        clock,
				partial:      tt.partial,
				dropped:      tt.dropped,
			}
			receiver, err := NewReceiver(ReceiverConfig{
				Endpoint:          endpoint,
				Clock:             clock,
				DeduplicationSize: 64,
			})
			if err != nil {
				t.Fatal(err)
			}
			var data []protocol.Data
			for _, id := range tt.ids {
				data = append(data, protocol.Data{
					PacketID:       id,
					DeadlineMicros: 1_000_000,
					Payload:        []byte{1},
				})
			}
			if err := receiver.deliverBatch(t.Context(), data); err != nil {
				t.Fatal(err)
			}
			if endpoint.calls != 1 {
				t.Fatalf("UDP attempts = %d, want 1 before remaining packets expired", endpoint.calls)
			}
			if receiver.deduplication.Highest() != tt.ids[0] || len(receiver.writeSlot) != 0 {
				t.Fatal("expiry changed the committed prefix or retained the write slot")
			}
		})
	}
}

func TestReceiverWriteBatchInvalidatedDeadlineReleasesBuffers(t *testing.T) {
	for _, tt := range []struct {
		name   string
		ids    []uint64
		writes int
	}{
		{name: "SingleRun", ids: []uint64{1, 2}},
		{name: "AfterLargerRun", ids: []uint64{4, 5, 6, 1, 2}, writes: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := &timingClock{}
			clock.now.Store(1000)
			endpoint := newTestEndpoint()
			receiver, err := NewReceiver(ReceiverConfig{
				Endpoint:          endpoint,
				Clock:             clock,
				DeduplicationSize: 64,
			})
			if err != nil {
				t.Fatal(err)
			}
			var data []protocol.Data
			for index, id := range tt.ids {
				deadline := uint64(2000)
				if index == len(tt.ids)-1 {
					deadline = 1000 + protocol.MaxPacketLifetimeMicros
				}
				data = append(data, protocol.Data{
					PacketID:       id,
					DeadlineMicros: deadline,
					Payload:        []byte{byte(id)},
				})
			}
			if err := receiver.ValidateDeadlines(data); err != nil {
				t.Fatal(err)
			}
			// Another lane can update the clock mapping between validation and acquisition of the UDP write slot.
			receiver.UpdateClock(clockmap.Mapping{OffsetMicros: 1000})
			if err := receiver.writeBatch(t.Context(), data); !errors.Is(err, ErrInvalidPacketDeadline) {
				t.Fatalf("invalidated deadline = %v, want deadline rejection", err)
			}
			if len(endpoint.writes) != tt.writes || len(receiver.writeSlot) != 0 {
				t.Fatalf("rejected batch wrote %d packets and retained %d write slots", len(endpoint.writes), len(receiver.writeSlot))
			}
			for index := range receiver.payloads {
				if receiver.payloads[index] != nil || receiver.packetIDs[index] != 0 || receiver.deadlines[index] != 0 {
					t.Fatalf("rejected batch retained buffer state at index %d", index)
				}
			}
		})
	}
}

func TestReceiverDeliverBatchDeadlineAfterClockChange(t *testing.T) {
	clock := &testClock{now: 1000}
	endpoint := &partialWriteEndpoint{
		testEndpoint: newTestEndpoint(),
		failureAt:    1,
		failure:      datagram.ErrDatagramDropped,
		afterFailure: func() { clock.now = 2000 },
	}
	receiver, err := NewReceiver(ReceiverConfig{
		Endpoint:          endpoint,
		Clock:             clock,
		ClockMapping:      clockmap.Mapping{OffsetMicros: -1000},
		DeduplicationSize: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	data := []protocol.Data{
		{PacketID: 2, DeadlineMicros: 2000, Payload: []byte{2}},
		{PacketID: 1, DeadlineMicros: 2000 + protocol.MaxPacketLifetimeMicros, Payload: []byte{1}},
	}
	if err := receiver.ValidateDeadlines(data); err != nil {
		t.Fatal(err)
	}
	receiver.UpdateClock(clockmap.Mapping{})
	// The second deadline is valid when submitted, although it exceeds the lifetime bound at the first run's check.
	if err := receiver.deliverBatch(t.Context(), data); err != nil {
		t.Fatal(err)
	}
	if endpoint.calls != 2 || len(endpoint.writes) != 1 || receiver.deduplication.Highest() != 1 {
		t.Fatal("clock change or dropped higher ID prevented valid subsequent delivery")
	}
	if payload := <-endpoint.writes; len(payload) != 1 || payload[0] != 1 {
		t.Fatal("delivered the wrong packet after the clock change")
	}
}

func TestSchedulerRunIdleAndDetachedExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var clockReads atomic.Uint64
		origin := time.Now()
		now := func() time.Time {
			clockReads.Add(1)
			return time.Unix(100, 0).Add(time.Since(origin))
		}
		budget, err := retention.NewBudget(retention.Limits{Packets: 4, Bytes: 4096})
		if err != nil {
			t.Fatal(err)
		}
		limits := packetqueue.Limits{Packets: 4, Bytes: 4096}
		queue, err := packetqueue.NewWithBudget[Packet](limits, budget, now)
		if err != nil {
			t.Fatal(err)
		}
		defer queue.Close()
		scheduler, err := NewScheduler(&Ingress{queue: queue})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- scheduler.Run(ctx) }()
		synctest.Wait()
		before := clockReads.Load()
		synctest.Sleep(time.Minute)
		synctest.Wait()
		if clockReads.Load() != before {
			t.Fatal("empty detached scheduler continued polling its clock")
		}
		for _, lifetime := range []time.Duration{2 * time.Second, time.Second} {
			if err := queue.Push(packetqueue.Item[Packet]{Size: 1024, Deadline: now().Add(lifetime)}); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		synctest.Sleep(time.Second)
		synctest.Wait()
		if got := budget.Usage(); got != (retention.Usage{Packets: 1, Bytes: 1024}) {
			t.Fatalf("first expiry retained %+v", got)
		}
		synctest.Sleep(time.Second)
		synctest.Wait()
		if got := budget.Usage(); got != (retention.Usage{}) {
			t.Fatalf("idle expired payloads retained %+v", got)
		}
		before = clockReads.Load()
		synctest.Sleep(time.Minute)
		synctest.Wait()
		if clockReads.Load() != before {
			t.Fatal("empty reclaimed scheduler continued polling")
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("scheduler exit = %v", err)
		}
	})
}

func TestLanePingResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
		clock := &timingClock{}
		clock.now.Store(1000)
		lane.clock = clock
		result := make(chan error, 1)
		go func() { result <- lane.ping(t.Context()) }()
		synctest.Wait()
		clock.now.Store(60_001_000)
		synctest.Sleep(time.Second)
		if err := <-result; !errors.Is(err, monotime.ErrResumed) {
			t.Fatalf("resume = %v, want resumed error", err)
		}
	})
}

type cancellationClosingCarrier struct {
	*testCarrier
	reading chan context.Context
	entered chan struct{}
}

func (c *cancellationClosingCarrier) ReadFrame(ctx context.Context) (protocol.Frame, error) {
	c.reading <- ctx
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	close(c.entered)
	// A WebSocket's underlying reader stops when the cancellation callback closes the carrier.
	frame, err := c.testCarrier.ReadFrame(context.WithoutCancel(ctx))
	if err != nil && ctx.Err() != nil {
		return protocol.Frame{}, ctx.Err()
	}
	return frame, err
}

func (c *cancellationClosingCarrier) Abort() error {
	ctx := <-c.reading
	if ctx.Err() != nil {
		// Exercise the ordering where read cancellation closes the socket before the lane owner aborts it.
		<-c.done
	}
	c.once.Do(func() {
		c.aborts <- struct{}{}
		close(c.done)
	})
	return nil
}

func TestLaneRunClockSyncTeardown(t *testing.T) {
	for _, tt := range []struct {
		name      string
		cause     error
		wantAbort bool
	}{
		{name: "SessionCancellation", cause: context.Canceled},
		{name: "LaneAbandonment", cause: ErrLaneAbandoned, wantAbort: true},
		{name: "SystemResume", cause: monotime.ErrResumed, wantAbort: true},
		{name: "ClockSyncTimeout", cause: context.DeadlineExceeded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				connection := &cancellationClosingCarrier{
					testCarrier: newTestCarrier(),
					reading:     make(chan context.Context, 1),
					entered:     make(chan struct{}),
				}
				lane := newTestLane(t, connection.testCarrier, newTestEndpoint())
				lane.carrier = connection
				lane.clockSyncTimeout = 10 * time.Second
				lane.pingTimeout = time.Minute
				clock := &timingClock{}
				lane.clock = clock
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(context.Canceled)
				result := make(chan error, 1)
				go func() { result <- lane.Run(ctx) }()
				<-connection.entered
				synctest.Wait()
				switch tt.cause {
				case monotime.ErrResumed:
					clock.now.Store(60_000_000)
					synctest.Sleep(time.Second)
				case context.DeadlineExceeded:
					synctest.Sleep(lane.clockSyncTimeout)
				default:
					cancel(tt.cause)
				}
				if err := <-result; !errors.Is(err, tt.cause) {
					t.Fatalf("Run() error = %v, want %v", err, tt.cause)
				}
				select {
				case <-connection.aborts:
					if !tt.wantAbort {
						t.Fatal("ordinary teardown discarded queued carrier bytes")
					}
				default:
					if tt.wantAbort {
						t.Fatal("read cancellation closed the carrier before abortive teardown")
					}
				}
				synctest.Wait()
			})
		})
	}
}

type timingReportObserver struct {
	*testLaneObserver
	reports atomic.Int64
	accept  atomic.Bool
}

func (o *timingReportObserver) RouteLaneProgress(_ protocol.LaneProgress, _ time.Time, complete func(bool)) bool {
	o.reports.Add(1)
	accepted := o.accept.Load()
	if accepted {
		complete(true)
	}
	return accepted
}

func testLaneReportIdleAndRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
		observer := &timingReportObserver{testLaneObserver: &testLaneObserver{}}
		lane.observer = observer
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- lane.report(ctx) }()
		synctest.Wait()
		synctest.Sleep(time.Minute)
		if observer.reports.Load() != 0 {
			t.Fatal("idle lane generated a report")
		}
		if err := lane.progress.addPing(1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		synctest.Sleep(lane.reportInterval)
		synctest.Wait()
		if observer.reports.Load() != 1 {
			t.Fatalf("small progress reports = %d, want 1", observer.reports.Load())
		}
		synctest.Sleep(4 * lane.reportInterval)
		synctest.Wait()
		if observer.reports.Load() != 2 {
			t.Fatalf("unsent report retries = %d, want 2", observer.reports.Load())
		}
		observer.accept.Store(true)
		synctest.Sleep(4 * lane.reportInterval)
		synctest.Wait()
		synctest.Sleep(time.Minute)
		if observer.reports.Load() != 3 {
			t.Fatalf("completed report continued retrying: %d", observer.reports.Load())
		}
		if err := lane.progress.addData(1, reportByteThreshold); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if observer.reports.Load() != 4 {
			t.Fatalf("threshold report was delayed: %d", observer.reports.Load())
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("report exit = %v", err)
		}
	})
}

type prefixErrorCarrier struct {
	*testCarrier
	frames []protocol.Frame
}

func (c *prefixErrorCarrier) ReadFrames(_ context.Context, frames []protocol.Frame) (int, error) {
	return copy(frames, c.frames), io.ErrUnexpectedEOF
}

func TestLaneReadValidPrefixBeforeError(t *testing.T) {
	for _, test := range []struct {
		name        string
		dataFrames  int
		ping        bool
		clockSync   bool
		invalidTail bool
		err         error
	}{
		{name: "Scalar", dataFrames: 1, err: io.ErrUnexpectedEOF},
		{name: "MaximumBatch", dataFrames: datagram.MaximumBatchSize, err: io.ErrUnexpectedEOF},
		{name: "InterleavedPing", dataFrames: 15, ping: true, err: io.ErrUnexpectedEOF},
		{name: "InitialClockSync", dataFrames: 15, clockSync: true, err: io.ErrUnexpectedEOF},
		{name: "InvalidControlTail", dataFrames: 15, invalidTail: true, err: protocol.ErrInvalidControlFrame},
	} {
		t.Run(test.name, func(t *testing.T) {
			connection := &prefixErrorCarrier{testCarrier: newTestCarrier()}
			endpoint := newTestEndpoint()
			endpoint.writes = make(chan []byte, datagram.MaximumBatchSize)
			lane := newTestLane(t, connection.testCarrier, endpoint)
			lane.carrier = connection
			observer := &timingSampleObserver{testLaneObserver: &testLaneObserver{}}
			lane.observer = observer
			confirmed := false
			if test.clockSync {
				lane.admissionTiming = AdmissionTiming{ReceiveMicros: 2, SendMicros: 2}
				lane.clockSyncTimeout = time.Second
				lane.clockSynced = func() { confirmed = true }
				frame, err := protocol.MarshalClockSync(protocol.ClockSync{ClientSendMicros: 1, ClientReceiveMicros: 3})
				if err != nil {
					t.Fatal(err)
				}
				connection.frames = append(connection.frames, frame)
			}
			var dataBytes uint64
			for index := 0; index < test.dataFrames; index++ {
				payload := relayWireGuardPacket(wgpacket.TransportData)
				payload[4] = byte(index)
				payload[1] = byte(index % 2)
				frame, err := protocol.MarshalData(protocol.Data{
					PacketID:       uint64(index + 1),
					DeadlineMicros: lane.clock.NowMicros() + 1_000_000,
					Payload:        payload,
				})
				if err != nil {
					t.Fatal(err)
				}
				connection.frames = append(connection.frames, frame)
				encoded, err := protocol.MarshalFrame(frame)
				if err != nil {
					t.Fatal(err)
				}
				dataBytes += uint64(len(encoded))
				if test.ping && index == 6 {
					ping, err := protocol.MarshalTimingPing(protocol.TimingPing{ID: 1})
					if err != nil {
						t.Fatal(err)
					}
					connection.frames = append(connection.frames, ping)
				}
			}
			if test.invalidTail {
				connection.frames = append(connection.frames, protocol.Frame{Type: protocol.FramePong})
			}
			if err := lane.read(t.Context()); !errors.Is(err, test.err) {
				t.Fatalf("read() error = %v, want %v", err, test.err)
			}
			if lane.progress.dataFrames != uint64(test.dataFrames) || lane.progress.dataBytes != dataBytes ||
				len(endpoint.writes) != test.dataFrames {
				t.Fatal("trailing carrier or control error discarded a complete valid prefix")
			}
			if !test.ping && lane.progress.revision != 1 {
				t.Fatal("consecutive Data frames were split into separate batches")
			}
			if test.ping && lane.progress.pingID != 1 {
				t.Fatal("interleaved Ping was omitted or counted as Data")
			}
			if test.clockSync && (!confirmed || observer.samples != 1) {
				t.Fatal("initial clock synchronization did not confirm and observe the generation")
			}
			for index := 0; index < test.dataFrames; index++ {
				if payload := <-endpoint.writes; payload[4] != byte(index) || payload[1] != byte(index%2) {
					t.Fatalf("unexpected UDP transport header at index %d: %x", index, payload[:16])
				}
			}
		})
	}
}

type timingSampleObserver struct {
	*testLaneObserver
	samples int
	sample  clockmap.Sample
}

func (o *timingSampleObserver) ObserveTiming(_ protocol.LaneID, _ uint64, sample clockmap.Sample) {
	o.samples++
	o.sample = sample
}

func TestNewLaneInitialTiming(t *testing.T) {
	for _, tt := range []struct {
		name     string
		sample   *clockmap.Sample
		wantErr  error
		rtt      uint64
		interval time.Duration
	}{
		{name: "Missing", interval: defaultReportInterval},
		{
			name: "Admission",
			sample: &clockmap.Sample{
				LocalSendMicros:     1000,
				RemoteReceiveMicros: 9000,
				RemoteSendMicros:    11_000,
				LocalReceiveMicros:  15_000,
			},
			rtt:      12_000,
			interval: 3 * time.Millisecond,
		},
		{name: "ZeroSpan", sample: &clockmap.Sample{}, rtt: 1, interval: time.Millisecond},
		{
			name: "ClockRateDifference",
			sample: &clockmap.Sample{
				RemoteSendMicros:   1001,
				LocalReceiveMicros: 1000,
			},
			interval: defaultReportInterval,
		},
		{
			name: "ReversedClientTimes",
			sample: &clockmap.Sample{
				LocalSendMicros:    1001,
				LocalReceiveMicros: 1000,
			},
			wantErr: protocol.ErrInvalidControlFrame,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := &testClock{now: 20_000}
			receiver, err := NewReceiver(ReceiverConfig{
				Endpoint:          newTestEndpoint(),
				Clock:             clock,
				DeduplicationSize: 64,
			})
			if err != nil {
				t.Fatal(err)
			}
			observer := &timingSampleObserver{testLaneObserver: &testLaneObserver{}}
			lane, err := NewLane(LaneConfig{
				Carrier:       newTestCarrier(),
				Receiver:      receiver,
				Store:         newTestStore(t, packetqueue.Limits{Packets: 8, Bytes: 8192}, time.Now),
				Clock:         clock,
				Observer:      observer,
				LaneID:        1,
				Generation:    1,
				InitialTiming: tt.sample,
			})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("NewLane() error = %v, want %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if got := lane.reportRTTMicros.Load(); got != tt.rtt {
				t.Fatalf("initial feedback RTT = %d, want %d", got, tt.rtt)
			}
			if got := lane.effectiveReportInterval(); got != tt.interval {
				t.Fatalf("initial report interval = %v, want %v", got, tt.interval)
			}
			if observer.samples != 0 {
				t.Fatal("initializing the report interval repeated the scheduler's admission sample")
			}
		})
	}
}

func TestLaneReadClockSync(t *testing.T) {
	for _, test := range []struct {
		name      string
		sync      protocol.ClockSync
		timing    AdmissionTiming
		malformed bool
		ignoreRTT bool
		err       error
	}{
		{
			name:   "AdmissionSample",
			sync:   protocol.ClockSync{ClientSendMicros: 1000, ClientReceiveMicros: 7000},
			timing: AdmissionTiming{ReceiveMicros: 9000, SendMicros: 11_000},
		},
		{
			name:   "QuantizedZeroRTT",
			sync:   protocol.ClockSync{ClientSendMicros: 1000, ClientReceiveMicros: 1000},
			timing: AdmissionTiming{ReceiveMicros: 2000, SendMicros: 2000},
		},
		{
			name:      "ClockRateDifference",
			sync:      protocol.ClockSync{ClientSendMicros: 100, ClientReceiveMicros: 5_000_100},
			timing:    AdmissionTiming{ReceiveMicros: 200, SendMicros: 5_000_201},
			ignoreRTT: true,
		},
		{name: "MalformedSample", malformed: true, err: protocol.ErrInvalidControlFrame},
		{
			name: "MaximumUncertainty",
			sync: protocol.ClockSync{
				ClientReceiveMicros: 2 * uint64(maximumClockUncertainty/time.Microsecond),
			},
		},
		{
			name: "MaximumTimestamp",
			sync: protocol.ClockSync{ClientSendMicros: math.MaxInt64, ClientReceiveMicros: math.MaxInt64},
		},
		{
			name: "TimestampOverflow",
			sync: protocol.ClockSync{
				ClientSendMicros:    1 << 63,
				ClientReceiveMicros: 1 << 63,
			},
			err: clockmap.ErrTimestampOverflow,
		},
		{
			name: "StaleSample",
			sync: protocol.ClockSync{
				ClientReceiveMicros: 2*uint64(maximumClockUncertainty/time.Microsecond) + 1,
			},
			err: ErrStaleClockSample,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
			lane.admissionTiming = test.timing
			observer := &timingSampleObserver{testLaneObserver: &testLaneObserver{}}
			lane.observer = observer
			frame, err := protocol.MarshalClockSync(test.sync)
			if err != nil {
				t.Fatal(err)
			}
			if test.malformed {
				frame.Payload = nil
			}
			err = lane.readClockSync(frame)
			if !errors.Is(err, test.err) {
				t.Fatalf("readClockSync() error = %v, want %v", err, test.err)
			}
			if test.err != nil {
				if observer.samples != 0 {
					t.Fatal("rejected admission timing reached the scheduler")
				}
				return
			}
			want := clockmap.Sample{
				LocalSendMicros:     test.sync.ClientSendMicros,
				RemoteReceiveMicros: test.timing.ReceiveMicros,
				RemoteSendMicros:    test.timing.SendMicros,
				LocalReceiveMicros:  test.sync.ClientReceiveMicros,
			}
			if test.ignoreRTT {
				if observer.samples != 0 || lane.reportRTTMicros.Load() != 0 {
					t.Fatal("admission clock-rate difference initialized a false RTT estimate")
				}
			} else if observer.samples != 1 || observer.sample != want {
				t.Fatalf("observed admission timing = %+v, want %+v", observer.sample, want)
			}
			mapping, err := clockmap.Estimate(want)
			if err != nil || lane.receiver.mapping != mapping {
				t.Fatalf("admission clock mapping = %+v, want %+v, error %v", lane.receiver.mapping, mapping, err)
			}
		})
	}

	t.Run("PerGeneration", func(t *testing.T) {
		clock := &testClock{now: 1200}
		receiver, err := NewReceiver(ReceiverConfig{
			Endpoint:          newTestEndpoint(),
			Clock:             clock,
			DeduplicationSize: 64,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Both generations exist before either completes its admission exchange.
		var lanes [2]*Lane
		for index, timing := range [...]AdmissionTiming{
			{ReceiveMicros: 120, SendMicros: 160},
			{ReceiveMicros: 1120, SendMicros: 1180},
		} {
			lanes[index], err = newObservedLane(LaneConfig{
				Carrier:          newTestCarrier(),
				Receiver:         receiver,
				Store:            newTestStore(t, packetqueue.Limits{Packets: 8, Bytes: 8192}, time.Now),
				Clock:            clock,
				LaneID:           1,
				Generation:       uint64(index + 1),
				AdmissionTiming:  timing,
				ClockSyncTimeout: time.Second,
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		frame, err := protocol.MarshalClockSync(protocol.ClockSync{ClientSendMicros: 100, ClientReceiveMicros: 200})
		if err != nil {
			t.Fatal(err)
		}
		for index, want := range [...]clockmap.Mapping{
			{OffsetMicros: -10, UncertaintyMicros: 30},
			{OffsetMicros: 1000, UncertaintyMicros: 20},
		} {
			if err := lanes[index].readClockSync(frame); err != nil {
				t.Fatal(err)
			}
			if receiver.mapping != want {
				t.Fatalf("generation %d mapping = %+v, want %+v", index+1, receiver.mapping, want)
			}
		}
	})
}

func TestLaneReadControlPongTiming(t *testing.T) {
	for _, tt := range []struct {
		name    string
		receive uint64
		remote  uint64
		samples int
		wantErr error
	}{
		{name: "UsableSample", receive: 8_000_000, samples: 1},
		{name: "ExcessUncertainty", receive: 10_000_002},
		{name: "MaximumTimestamp", receive: 100, remote: math.MaxInt64, samples: 1},
		{name: "TimestampOverflow", receive: 100, remote: math.MaxInt64 + 1, wantErr: clockmap.ErrTimestampOverflow},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
			clock := &timingClock{}
			clock.now.Store(tt.receive)
			lane.clock = clock
			observer := &timingSampleObserver{testLaneObserver: &testLaneObserver{}}
			lane.observer = observer
			precise := clockmap.Mapping{OffsetMicros: 100, UncertaintyMicros: 100}
			lane.receiver.UpdateClock(precise)
			lane.startPing(1)
			lane.recordPingSend(1, 0)
			lane.recordPingWritten(1, time.Now())
			frame, err := protocol.MarshalTimingPong(protocol.TimingPong{
				ID: 1, ReceiveMicros: tt.remote, SendMicros: tt.remote,
			})
			if err != nil {
				t.Fatal(err)
			}
			pendingSync := false
			err = lane.readControl(t.Context(), frame, &pendingSync)
			if !errors.Is(err, tt.wantErr) || IsProtocolViolation(err) != (tt.wantErr != nil) {
				t.Fatalf("readControl() = %v, want %v", err, tt.wantErr)
			}
			if pending, _ := lane.pingState(time.Now()); pending || observer.samples != tt.samples {
				t.Fatalf("Pong liveness or sample filtering failed: pending %t, samples %d", pending, observer.samples)
			}
			if tt.samples == 0 && lane.receiver.mapping != precise {
				t.Fatal("late Pong replaced the usable session clock mapping")
			}
		})
	}
}
