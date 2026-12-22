package relay

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/packetqueue"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/wgpacket"
)

func TestLaneSendLaneProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
		parsedAt := time.Now()
		report := protocol.LaneProgress{
			LaneID:     2,
			Generation: 3,
			DataFrames: 4,
			PingID:     5,
		}
		synctest.Sleep(10 * time.Millisecond)
		called := false
		if !lane.SendLaneProgress(report, parsedAt, func() { called = true }) {
			t.Fatal("report was not queued")
		}
		synctest.Sleep(15 * time.Millisecond)
		request := <-lane.control
		frame, err := request.build(lane.clock.NowMicros())
		if err != nil {
			t.Fatal(err)
		}
		got, err := protocol.ParseLaneProgress(frame)
		want := report
		want.DelayMicros = 25_000
		if err != nil || got != want || called {
			t.Fatalf("report = %+v, error %v, completion %t", got, err, called)
		}
		request.sent()
		if !called {
			t.Fatal("report completion was lost")
		}
		for range cap(lane.control) {
			lane.control <- controlWrite{}
		}
		if lane.SendLaneProgress(report, parsedAt, nil) {
			t.Fatal("full control queue accepted a report")
		}
	})
}

func TestLanePingExposure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
		for range cap(lane.control) {
			lane.control <- controlWrite{}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- lane.ping(ctx) }()
		synctest.Sleep(lane.pingInterval)
		synctest.Wait()
		for len(lane.control) > 0 {
			<-lane.control
		}
		if lane.ValidatePingProgress(1) {
			t.Fatal("unqueued ping was exposed")
		}
		synctest.Sleep(3 * lane.pingInterval)
		synctest.Wait()
		request := <-lane.control
		frame, err := request.build(lane.clock.NowMicros())
		if err != nil {
			t.Fatal(err)
		}
		ping, err := protocol.ParseTimingPing(frame)
		if err != nil || ping.ID != 1 || !lane.ValidatePingProgress(1) || lane.ValidatePingProgress(2) {
			t.Fatalf("ping = %+v, error %v", ping, err)
		}
		if !lane.pendingPingAt.IsZero() {
			t.Fatal("parse exposure started the write inactivity timeout")
		}
		cancel()
		<-result
	})
}

func TestLanePingIDExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
		lane.exposedPingID.Store(math.MaxUint64 - 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- lane.ping(ctx) }()
		request := <-lane.control
		frame, err := request.build(123)
		if err != nil {
			t.Fatal(err)
		}
		ping, err := protocol.ParseTimingPing(frame)
		if err != nil || ping.ID != math.MaxUint64 {
			t.Fatalf("last Ping = %+v, %v", ping, err)
		}
		request.sent()
		if _, ok := lane.completePing(ping.ID); !ok {
			t.Fatal("last Pong did not complete the request")
		}
		select {
		case err := <-result:
			if !errors.Is(err, ErrPingIDExhausted) {
				t.Fatalf("ping() = %v, want %v", err, ErrPingIDExhausted)
			}
		case <-lane.control:
			t.Fatal("queued a Ping after ID exhaustion")
		}
	})
}

func TestLaneEffectiveReportInterval(t *testing.T) {
	lane := &Lane{reportInterval: 25 * time.Millisecond}
	for _, tt := range []struct {
		rtt  uint64
		want time.Duration
	}{
		{want: 25 * time.Millisecond},
		{rtt: 1, want: time.Millisecond},
		{rtt: 40_000, want: 10 * time.Millisecond},
		{rtt: 200_000, want: 25 * time.Millisecond},
	} {
		lane.reportRTTMicros.Store(tt.rtt)
		if got := lane.effectiveReportInterval(); got != tt.want {
			t.Fatalf("RTT %d: interval %v, want %v", tt.rtt, got, tt.want)
		}
	}
}

func TestLaneObserveTiming(t *testing.T) {
	for _, tt := range []struct {
		name   string
		sample clockmap.Sample
		want   uint64
		ignore bool
	}{
		{name: "ZeroSpan", want: 1},
		{name: "EqualProcessing", sample: clockmap.Sample{RemoteSendMicros: 20, LocalReceiveMicros: 20}, want: 1},
		{name: "LongerProcessing", sample: clockmap.Sample{RemoteSendMicros: 21, LocalReceiveMicros: 20}, want: 100_000, ignore: true},
		{name: "PositiveRTT", sample: clockmap.Sample{RemoteSendMicros: 15, LocalReceiveMicros: 20}, want: 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
			observer := &timingSampleObserver{testLaneObserver: &testLaneObserver{}}
			lane.observer = observer
			lane.reportInterval = defaultReportInterval
			lane.reportRTTMicros.Store(100_000)
			lane.observeTiming(tt.sample)
			if got := lane.reportRTTMicros.Load(); got != tt.want {
				t.Fatalf("feedback RTT = %d, want %d", got, tt.want)
			}
			wantInterval := time.Millisecond
			wantSamples := 1
			if tt.ignore {
				wantInterval = defaultReportInterval
				wantSamples = 0
			}
			if got := lane.effectiveReportInterval(); got != wantInterval || observer.samples != wantSamples {
				t.Fatalf("feedback interval = %v, samples = %d, want %v and %d", got, observer.samples, wantInterval, wantSamples)
			}
		})
	}
}

func TestSchedulerSelectTransportCandidatesKeepsHealthyPrimary(t *testing.T) {
	first := schedulerLaneWithLimits(t, 1, 1, 2000, 1_000_000, packetqueue.Limits{Packets: 64, Bytes: 1 << 20})
	second := schedulerLaneWithLimits(t, 2, 1, 2000, 1_000_000, packetqueue.Limits{Packets: 64, Bytes: 1 << 20})
	lanes := map[protocol.LaneID]*scheduledLane{1: first, 2: second}
	store := first.registration.Store
	t.Cleanup(func() { releaseTransmissions(store.drain()) })
	for id := uint64(1); id <= 16; id++ {
		transmission := schedulerTransmission(id, wgpacket.TransportData, time.Now().Add(time.Second))
		payload := make([]byte, 1400)
		copy(payload, transmission.packet.Payload)
		transmission.packet.Release()
		transmission.packet = datagram.Packet{Kind: wgpacket.TransportData, Payload: payload}
		transmission.size = uint32(dataFrameSize(transmission.data()))
		if err := store.push(transmission); err != nil {
			t.Fatal(err)
		}
		takeOneTransmission(t, store)
	}
	var scheduler Scheduler
	now := time.Now()
	if got := scheduler.selectTransportCandidates(lanes, 1, 1500, math.MaxUint64, now); got.lanes[0] != first {
		t.Fatal("unreported committed work caused same-path striping")
	}
	if err := store.push(schedulerTransmission(17, wgpacket.TransportData, time.Now().Add(time.Second))); err != nil {
		t.Fatal(err)
	}
	if got := scheduler.selectTransportCandidates(lanes, 1, 1500, math.MaxUint64, now); got.lanes[0] != first {
		t.Fatal("queued work caused same-path striping without a capacity improvement")
	}
	first.degraded = true
	if got := scheduler.selectTransportCandidates(lanes, 1, 1500, math.MaxUint64, now); got.lanes[0] != second {
		t.Fatal("degraded preferred lane blocked failover")
	}
	first.degraded = false
	takeOneTransmission(t, store)
	second.registration.PathGroupID = 2
	if got := scheduler.selectTransportCandidates(lanes, 1, 1500, math.MaxUint64, now); got.lanes[0] != first {
		t.Fatal("a distinct path group alone displaced the healthy primary")
	}
}

func TestScheduledLaneDeliveryWindow(t *testing.T) {
	lane := schedulerLaneWithLimits(t, 1, 1, 200_000, 1_000_000, packetqueue.Limits{Packets: 65_536, Bytes: 32 << 20})
	lane.rateObserved = true
	if got := lane.deliveryWindowBytes(); got != 904_096 {
		t.Fatalf("initial window = %d", got)
	}
	lane.deliveryRate = 120_000_000
	if got := lane.deliveryWindowBytes(); got != 32<<20 {
		t.Fatalf("high-bandwidth window = %d", got)
	}
	lane.feedbackDelayMicros = math.MaxUint64
	if got := lane.deliveryWindowBytes(); got != 32<<20 {
		t.Fatalf("overflow window = %d", got)
	}
	lane.feedbackDelayMicros = 0
	lane.rttMicros = 1
	lane.deliveryRate = 1
	if got := lane.deliveryWindowBytes(); got != minimumDeliveryWindow {
		t.Fatalf("small-packet floor = %d", got)
	}
	if !lane.canAccept(minimumDeliveryWindow+1) || !lane.canAccept(32<<20) || lane.canAccept(32<<20+1) {
		t.Fatal("memory admission did not preserve the hard cap independently of flight credit")
	}
	lane.rateObserved = false
	if lane.deliveryWindowBytes() != initialDeliveryWindow || !lane.canAccept(initialDeliveryWindow+1) {
		t.Fatal("startup flight credit incorrectly limited buffered admission")
	}
}

func TestScheduledLaneFeedbackDelayIncludesReportWait(t *testing.T) {
	lane := schedulerLaneWithLimits(t, 1, 1, 20_000, 1_000_000, packetqueue.Limits{Packets: 65_536, Bytes: 32 << 20})
	source := schedulerLane(t, 2, 2, 100_000, 1_000_000)
	source.minimumRTTMicros = 100_000
	var scheduler Scheduler
	var preferred protocol.LaneID
	result := make(chan error, 1)
	scheduler.applyEvent(map[protocol.LaneID]*scheduledLane{1: lane, 2: source}, &preferred, schedulerEvent{
		kind:       schedulerReport,
		laneID:     2,
		generation: 1,
		report: protocol.LaneProgress{
			LaneID:      1,
			Generation:  1,
			PingID:      1,
			DelayMicros: 25_000,
		},
		result: result,
	}, time.Now(), false)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if lane.feedbackDelayMicros != 75_000 {
		t.Fatalf("feedback delay = %d", lane.feedbackDelayMicros)
	}
	if window := lane.registration.Store.deliveryWindow; window != lane.deliveryWindowBytes() {
		t.Fatalf("sampling window = %d, want %d after feedback", window, lane.deliveryWindowBytes())
	}
	scheduler.applyEvent(map[protocol.LaneID]*scheduledLane{1: lane}, &preferred, schedulerEvent{
		kind:       schedulerTiming,
		laneID:     1,
		generation: 1,
		timing: clockmap.Sample{
			LocalSendMicros:     1000,
			RemoteReceiveMicros: 2000,
			RemoteSendMicros:    2000,
			LocalReceiveMicros:  11_000,
		},
	}, time.Now(), false)
	if window := lane.registration.Store.deliveryWindow; window != lane.deliveryWindowBytes() {
		t.Fatalf("sampling window = %d, want %d after timing", window, lane.deliveryWindowBytes())
	}
	if saturatingAdd(math.MaxUint64, 1) != math.MaxUint64 {
		t.Fatal("feedback delay wrapped")
	}
}

func TestLanePhaseSpreadsCompactIdentifiers(t *testing.T) {
	const spread = 250 * time.Millisecond
	earliest, latest := spread, time.Duration(0)
	for id := protocol.LaneID(1); id <= 16; id++ {
		phase := lanePhase(id, 1, spread)
		if phase < 0 || phase >= spread || phase != lanePhase(id, 1, spread) || phase == lanePhase(id, 2, spread) {
			t.Fatalf("invalid stable phase %v for lane %d", phase, id)
		}
		earliest = min(earliest, phase)
		latest = max(latest, phase)
	}
	if latest-earliest < spread/2 {
		t.Fatalf("compact lane IDs clustered within %v", latest-earliest)
	}
}

func TestReceiverDeliverQuantizedDeadline(t *testing.T) {
	for _, test := range []struct {
		name   string
		offset int64
	}{
		{name: "SameClock"},
		{name: "ReceiverAhead", offset: 10_000},
		{name: "ReceiverBehind", offset: -10_000},
	} {
		t.Run(test.name, func(t *testing.T) {
			clock := new(testClock)
			endpoint := newTestEndpoint()
			receiver, err := NewReceiver(ReceiverConfig{
				Endpoint:          endpoint,
				Clock:             clock,
				ClockMapping:      clockmap.Mapping{OffsetMicros: test.offset},
				DeduplicationSize: 64,
			})
			if err != nil {
				t.Fatal(err)
			}
			payload := relayWireGuardPacket(wgpacket.TransportData)
			for phase := range protocol.DeadlineResolutionMicros {
				senderNow := uint64(100_000) + phase
				clock.now = uint64(int64(senderNow) + test.offset)
				frame, err := protocol.MarshalData(protocol.Data{
					PacketID:       phase + 1,
					DeadlineMicros: senderNow + protocol.MaxPacketLifetimeMicros,
					Payload:        payload,
				})
				if err != nil {
					t.Fatalf("phase %d: MarshalData() error = %v", phase, err)
				}
				data, err := protocol.ConsumeData(frame)
				if err != nil {
					t.Fatalf("phase %d: ConsumeData() error = %v", phase, err)
				}
				if err := receiver.deliverOne(t.Context(), data); err != nil {
					t.Fatalf("phase %d: maximum-lifetime delivery error = %v", phase, err)
				}
				select {
				case got := <-endpoint.writes:
					if string(got) != string(payload) {
						t.Fatalf("phase %d: delivered payload differs", phase)
					}
				default:
					t.Fatalf("phase %d: maximum-lifetime packet was not delivered", phase)
				}
				data.PacketID += protocol.DeadlineResolutionMicros
				data.DeadlineMicros += protocol.DeadlineResolutionMicros
				if err := receiver.deliverOne(t.Context(), data); !errors.Is(err, ErrInvalidPacketDeadline) {
					t.Fatalf("phase %d: excessive lifetime error = %v", phase, err)
				}
				if len(endpoint.writes) != 0 {
					t.Fatalf("phase %d: excessive-lifetime packet reached UDP", phase)
				}
			}
		})
	}
}
