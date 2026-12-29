package relay

import (
	"context"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/packetqueue"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/wgpacket"
)

func TestLaneProgressStallMicrosRecentRTT(t *testing.T) {
	for _, tt := range []struct {
		name    string
		latest  uint64
		elapsed time.Duration
		want    uint64
	}{
		{name: "RecentRTTStep", latest: 1_200_000, elapsed: 1200 * time.Millisecond},
		{name: "ActualStall", latest: 1_200_000, elapsed: 3 * time.Second, want: 3_000_000},
		{name: "FreshRTTRestored", latest: 10_000, elapsed: 1200 * time.Millisecond, want: 1_200_000},
		{name: "Overflow", latest: math.MaxUint64, elapsed: time.Hour},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Unix(100, 0)
			lane := &scheduledLane{
				rttMicros:       150_000,
				latestRTTMicros: tt.latest,
				deliveryRate:    1_000_000,
				lastProgressAt:  now,
			}
			if got := laneProgressStallMicros(lane, now.Add(tt.elapsed), now, 1200); got != tt.want {
				t.Fatalf("laneProgressStallMicros() = %d, want %d with latest RTT %d", got, tt.want, tt.latest)
			}
		})
	}
}

func TestSchedulerCheckAbandonmentRecentRTT(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		queue, err := packetqueue.New[Packet](packetqueue.Limits{Packets: 8, Bytes: 8192})
		if err != nil {
			t.Fatal(err)
		}
		defer queue.Close()
		scheduler, err := NewScheduler(&Ingress{queue: queue})
		if err != nil {
			t.Fatal(err)
		}
		now := queue.Now()
		primary := schedulerLane(t, 2, 1, 150_000, 1_000_000)
		primary.latestRTTMicros = 1_200_000
		primary.lastProgressAt = now
		alternate := schedulerLane(t, 1, 1, 48_000, 2000)
		alternate.registration.Store.transportReported.Store(0)
		lanes := map[protocol.LaneID]*scheduledLane{1: alternate, 2: primary}
		for _, lane := range lanes {
			lane.registration.Store.now = queue.Now
			defer func() { releaseTransmissions(lane.registration.Store.drain()) }()
		}
		for id := uint64(1); id <= 2; id++ {
			if err := primary.registration.Store.push(schedulerTransmission(id, wgpacket.TransportData, now.Add(5*time.Second))); err != nil {
				t.Fatal(err)
			}
		}
		takeOneTransmission(t, primary.registration.Store)
		ctx, cancel := context.WithCancel(t.Context())
		defer func() {
			cancel()
			scheduler.updateMeasurementDrain(lanes, false)
		}()
		scheduler.beginMeasurementDrain(ctx, protocol.LaneGeneration{LaneID: 2, Generation: 1}, false, nil)
		preferred := protocol.LaneID(2)
		scheduler.applyEvent(lanes, &preferred, <-scheduler.events, now, false)
		if scheduler.measurementQuiet {
			t.Fatal("fixture did not retain queued work while preparing")
		}
		time.Sleep(1200 * time.Millisecond)
		scheduler.checkAbandonment(lanes, &preferred, queue.Now())
		if primary.degraded || preferred != 2 {
			t.Fatal("a fresh feedback cycle was classified as stalled during measurement preparation")
		}
		time.Sleep(2 * time.Second)
		scheduler.checkAbandonment(lanes, &preferred, queue.Now())
		if !primary.degraded {
			t.Fatal("recent RTT prevented detection of a real multi-cycle stall")
		}
	})
}

func TestSchedulerMaintainLanes(t *testing.T) {
	for _, tt := range []struct {
		name        string
		report      protocol.LaneProgress
		wantError   error
		wantAbandon bool
	}{
		{name: "Progress", report: protocol.LaneProgress{LaneID: 1, Generation: 2, DataFrames: 1}},
		{name: "OldGeneration", report: protocol.LaneProgress{LaneID: 1, Generation: 1, DataFrames: 1}, wantAbandon: true},
		{name: "Duplicate", report: protocol.LaneProgress{LaneID: 1, Generation: 2}, wantAbandon: true},
		{
			name: "UnsentFrame", report: protocol.LaneProgress{LaneID: 1, Generation: 2, DataFrames: 2},
			wantError: ErrInvalidLaneProgress, wantAbandon: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Unix(123, 0)
			queue, err := packetqueue.NewWithClock[Packet](packetqueue.Limits{Packets: 8, Bytes: 8192},
				func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			defer queue.Close()
			scheduler, err := NewScheduler(&Ingress{queue: queue})
			if err != nil {
				t.Fatal(err)
			}
			primary := schedulerLane(t, 1, 1, 10_000, 1_000_000)
			primary.registration.Generation = 2
			primary.lastProgressAt = now
			store := primary.registration.Store
			store.now = queue.Now
			defer store.discard()
			if err := store.push(schedulerTransmission(1, wgpacket.TransportData, now.Add(time.Second))); err != nil {
				t.Fatal(err)
			}
			takeOneTransmission(t, store)
			alternate := schedulerLane(t, 2, 2, 10_000, 1_000_000)
			lanes := map[protocol.LaneID]*scheduledLane{1: primary, 2: alternate}
			preferred := protocol.LaneID(1)

			// The tick wins the select after feedback has arrived behind another event. A new event
			// arriving during the check must wait for the next scheduler turn.
			alternate.registration.ValidatePingProgress = func(uint64) bool {
				scheduler.events <- schedulerEvent{kind: schedulerTiming, laneID: 2, generation: 1}
				return true
			}
			now = now.Add(time.Millisecond)
			enqueue := func(report protocol.LaneProgress) chan error {
				result := make(chan error, 1)
				scheduler.events <- schedulerEvent{
					kind: schedulerReport, laneID: 2, generation: 1, report: report,
					receiveMicros: uint64(now.UnixMicro()), result: result,
				}
				return result
			}
			first := enqueue(protocol.LaneProgress{LaneID: 2, Generation: 1, PingID: 1})
			second := enqueue(tt.report)
			now = now.Add(minimumProgressStall)
			scheduler.maintainLanes(t.Context(), lanes, &preferred, false)
			if len(scheduler.events) != 1 || len(first) != 1 || len(second) != 1 {
				t.Fatal("maintenance did not process exactly the events queued at the start of the tick")
			}
			if err := <-first; err != nil {
				t.Fatal(err)
			}
			if err := <-second; err != tt.wantError {
				t.Fatalf("report error = %v, want %v", err, tt.wantError)
			}
			if primary.abandoning != tt.wantAbandon || primary.degraded != tt.wantAbandon {
				t.Fatalf("abandoning = %t, degraded = %t, want both %t", primary.abandoning, primary.degraded, tt.wantAbandon)
			}
		})
	}
}
