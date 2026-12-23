package relay

import (
	"slices"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/packetqueue"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/wgpacket"
)

func TestSchedulerFillTransportProbeGroups(t *testing.T) {
	now := time.Unix(100, 0)
	for _, tt := range []struct {
		name          string
		preferred     protocol.LaneID
		blockedSecond bool
		want          []protocol.LaneID
		configure     func(first, second, third *scheduledLane)
	}{
		{name: "LowestRTT", want: []protocol.LaneID{2, 3}},
		{name: "PrimaryPreferred", preferred: 1, want: []protocol.LaneID{3}},
		{
			name:      "StableLaneID",
			want:      []protocol.LaneID{1, 3},
			configure: func(first, _, _ *scheduledLane) { first.rttMicros = 10_000 },
		},
		{
			name:      "DegradedSibling",
			want:      []protocol.LaneID{1, 3},
			configure: func(_, second, _ *scheduledLane) { second.degraded = true },
		},
		{
			name:      "AbandoningSibling",
			want:      []protocol.LaneID{1, 3},
			configure: func(_, second, _ *scheduledLane) { second.abandoning = true },
		},
		{
			name:      "DegradedPrimary",
			preferred: 1,
			want:      []protocol.LaneID{2, 3},
			configure: func(first, _, _ *scheduledLane) { first.degraded = true },
		},
		{
			name:      "AbandoningPrimary",
			preferred: 1,
			want:      []protocol.LaneID{2, 3},
			configure: func(first, _, _ *scheduledLane) { first.abandoning = true },
		},
		{
			name:      "SingleHealthyGroup",
			configure: func(_, _, third *scheduledLane) { third.degraded = true },
		},
		{
			name:      "ActivePeriodBeatsChangedRTT",
			want:      []protocol.LaneID{1, 3},
			configure: func(first, _, _ *scheduledLane) { first.probeUntil = now.Add(time.Second) },
		},
		{
			name:      "ActivePrimary",
			preferred: 1,
			want:      []protocol.LaneID{1, 3},
			configure: func(first, _, _ *scheduledLane) { first.probeUntil = now.Add(time.Second) },
		},
		{
			name:      "ActivePrimarySibling",
			preferred: 1,
			want:      []protocol.LaneID{2, 3},
			configure: func(_, second, _ *scheduledLane) { second.probeUntil = now.Add(time.Second) },
		},
		{name: "BlockedRepresentative", blockedSecond: true, want: []protocol.LaneID{3}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			first := schedulerLaneWithLimits(t, 1, 1, 20_000, 1_000_000, packetqueue.Limits{Packets: 64, Bytes: 128 * 1024})
			second := schedulerLaneWithLimits(t, 2, 1, 10_000, 1_000_000, packetqueue.Limits{Packets: 64, Bytes: 128 * 1024})
			third := schedulerLaneWithLimits(t, 3, 2, 30_000, 1_000_000, packetqueue.Limits{Packets: 64, Bytes: 128 * 1024})
			lanes := map[protocol.LaneID]*scheduledLane{1: first, 2: second, 3: third}
			for _, lane := range lanes {
				lane.rateObserved = false
				lane.registration.Store.now = func() time.Time { return now }
				t.Cleanup(func() { releaseTransmissions(lane.registration.Store.drain()) })
			}
			if tt.configure != nil {
				tt.configure(first, second, third)
			}
			if tt.blockedSecond {
				if err := second.registration.Store.pushAt(retainedTransmission{
					deadlineMicros: uint64(now.Add(time.Hour).UnixMicro()),
					packet:         datagram.Packet{Payload: probePadding[:]},
				}, now); err != nil {
					t.Fatal(err)
				}
			}
			before := make(map[protocol.LaneID]int, len(lanes))
			deadlines := make(map[protocol.LaneID]time.Time, len(lanes))
			for id, lane := range lanes {
				before[id], _ = lane.registration.Store.backlog()
				deadlines[id] = lane.probeUntil
			}
			var scheduler Scheduler
			for range len(lanes) + 1 {
				if !scheduler.fillTransportProbe(lanes, tt.preferred, now, 0) {
					break
				}
			}
			var probed []protocol.LaneID
			for id, lane := range lanes {
				packets, _ := lane.registration.Store.backlog()
				if packets > before[id] {
					probed = append(probed, id)
				}
				if now.Before(deadlines[id]) && (!lane.probeUntil.Equal(deadlines[id]) || lane.probeBytes == 0) {
					t.Fatal("active discovery period changed its deadline or did not continue")
				}
			}
			slices.Sort(probed)
			if !slices.Equal(probed, tt.want) {
				t.Fatalf("probed lanes = %v, want %v", probed, tt.want)
			}
			if len(scheduler.probeGroups) != 0 {
				t.Fatal("group scratch storage retained lane references")
			}
		})
	}
}

func TestSchedulerFillTransportProbeReelectsAfterActivePeriod(t *testing.T) {
	now := time.Unix(100, 0)
	first := schedulerLane(t, 1, 1, 10_000, defaultInitialRateBytesPerSecond)
	second := schedulerLane(t, 2, 1, 20_000, defaultInitialRateBytesPerSecond)
	primary := schedulerLane(t, 3, 2, 30_000, defaultInitialRateBytesPerSecond)
	lanes := map[protocol.LaneID]*scheduledLane{1: first, 2: second, 3: primary}
	for _, lane := range lanes {
		lane.rateObserved = false
		lane.registration.Store.now = func() time.Time { return now }
		t.Cleanup(lane.registration.Store.discard)
	}
	var scheduler Scheduler
	if !scheduler.fillTransportProbe(lanes, 3, now, 0) || scheduler.lastProbeLane != 1 {
		t.Fatal("the first representative did not start discovery")
	}
	takeOneTransmission(t, first.registration.Store)
	now = now.Add(time.Millisecond)
	if _, err := first.applyReport(protocol.LaneProgress{DataFrames: 1}, uint64(now.UnixMicro()), now); err != nil {
		t.Fatal(err)
	}
	second.rttMicros = 5_000
	if !scheduler.fillTransportProbe(lanes, 3, now, 0) || scheduler.lastProbeLane != 1 {
		t.Fatal("the active representative did not continue after the RTT change")
	}
	now = first.probeUntil
	scheduler.recordTransportDemand(baseTransportProbeBytes, now)
	if scheduler.fillTransportProbe(lanes, 3, now, 0) {
		t.Fatal("a new RTT winner bypassed the path group's cooldown")
	}
	now = first.nextProbeAt
	if scheduler.fillTransportProbe(lanes, 3, now, 0) {
		t.Fatal("a new RTT winner started discovery on an idle path")
	}
	scheduler.recordTransportDemand(baseTransportProbeBytes, now)
	if !scheduler.fillTransportProbe(lanes, 3, now, 0) {
		t.Fatal("recent traffic did not permit a new election after cooldown")
	}
	if packets, _ := second.registration.Store.backlog(); packets != 1 {
		t.Fatalf("new RTT winner retained %d probes, want 1", packets)
	}
}

func TestSchedulerFillTransportProbeLateSibling(t *testing.T) {
	now := time.Unix(100, 0)
	first := schedulerLane(t, 1, 1, 10_000, defaultInitialRateBytesPerSecond)
	primary := schedulerLane(t, 2, 2, 20_000, defaultInitialRateBytesPerSecond)
	lanes := map[protocol.LaneID]*scheduledLane{1: first, 2: primary}
	for _, lane := range lanes {
		lane.registration.Store.now = func() time.Time { return now }
		t.Cleanup(lane.registration.Store.discard)
	}
	var scheduler Scheduler
	preferred := primary.registration.LaneID
	if !scheduler.fillTransportProbe(lanes, preferred, now, 0) {
		t.Fatal("initial discovery did not start")
	}
	for _, group := range []byte{1, 3} {
		store := newTestStore(t, packetqueue.Limits{Packets: 8, Bytes: 64 * 1024}, func() time.Time { return now })
		t.Cleanup(store.discard)
		registration := schedulerRegistration(byte(len(lanes)+1), group, store)
		result := make(chan error, 1)
		scheduler.applyEvent(lanes, &preferred, schedulerEvent{
			kind:         schedulerRegister,
			registration: registration,
			result:       result,
		}, now, false)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
	if !scheduler.fillTransportProbe(lanes, preferred, now, 0) || scheduler.lastProbeLane != 4 {
		t.Fatal("a newly connected path group did not get initial discovery")
	}
	delete(lanes, 1)
	now = first.probeUntil
	if scheduler.fillTransportProbe(lanes, preferred, now, 0) || !lanes[3].probeUntil.IsZero() {
		t.Fatal("a late sibling restarted discovery after the representative left")
	}
	now = first.nextProbeAt
	scheduler.recordTransportDemand(baseTransportProbeBytes, now)
	if !scheduler.fillTransportProbe(lanes, preferred, now, 0) || scheduler.lastProbeLane != 3 {
		t.Fatal("the late sibling did not become eligible after cooldown")
	}
}

func TestSchedulerRecordTransportPrimaryGroupCooldown(t *testing.T) {
	now := time.Unix(100, 0)
	lanes := make(map[protocol.LaneID]*scheduledLane)
	for index, group := range []byte{1, 1, 2, 2, 3} {
		lane := schedulerLane(t, byte(index+1), group, 10_000, defaultInitialRateBytesPerSecond)
		lanes[lane.registration.LaneID] = lane
		t.Cleanup(lane.registration.Store.discard)
	}
	var scheduler Scheduler
	scheduler.recordTransportPrimary(lanes, 1, lanes[3], now)
	for _, id := range []protocol.LaneID{1, 2, 3, 4} {
		if lanes[id].nextProbeAt != now.Add(transportProbeInterval) {
			t.Fatalf("lane %d did not share the primary change cooldown", id)
		}
	}
	if !lanes[5].nextProbeAt.IsZero() {
		t.Fatal("a primary change delayed discovery on an unrelated path")
	}
}

func TestSchedulerInvalidateLaneStatePrimaryDeparture(t *testing.T) {
	for _, mode := range []string{"Remove", "Replace", "PeerAbandon", "LocalAbandon"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Unix(100, 0)
			limits := packetqueue.Limits{Packets: 8, Bytes: 64 * 1024}
			ingress, err := packetqueue.NewWithClock[Packet](limits, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			defer ingress.Close()
			scheduler := Scheduler{ingress: ingress, transportHoldUntil: now.Add(time.Second)}
			scheduler.recordTransportDemand(60_000, now)
			preferred := protocol.LaneID(1)
			lanes := map[protocol.LaneID]*scheduledLane{
				1: schedulerLane(t, 1, 1, 5_000, 1_000_000),
				2: schedulerLane(t, 2, 1, 20_000, 1_000_000),
				3: schedulerLane(t, 3, 2, 10_000, 1_000_000),
			}
			for _, lane := range lanes {
				lane.registration.Store.now = func() time.Time { return now }
				t.Cleanup(lane.registration.Store.discard)
			}
			otherCooldown := now.Add(time.Second)
			lanes[3].nextProbeAt = otherCooldown
			if mode == "LocalAbandon" {
				lanes[1].lastProgressAt = now
				store := lanes[1].registration.Store
				if err := store.push(schedulerTransmission(1, wgpacket.TransportData, now.Add(5*time.Second))); err != nil {
					t.Fatal(err)
				}
				takeOneTransmission(t, store)
				now = now.Add(400 * time.Millisecond)
				scheduler.checkAbandonment(lanes, &preferred, now)
			} else {
				event := schedulerEvent{
					kind:       schedulerRemove,
					laneID:     1,
					generation: 1,
					result:     make(chan error, 1),
				}
				switch mode {
				case "Replace":
					store := newTestStore(t, limits, func() time.Time { return now })
					t.Cleanup(store.discard)
					event.kind = schedulerRegister
					event.registration = schedulerRegistration(1, 1, store)
					event.registration.Generation++
				case "PeerAbandon":
					event.kind = schedulerPeerAbandon
				}
				scheduler.applyEvent(lanes, &preferred, event, now, false)
				if err := <-event.result; err != nil {
					t.Fatal(err)
				}
			}
			if !preferred.IsZero() || !scheduler.transportHoldUntil.IsZero() {
				t.Fatal("the departing primary retained its preference or hold")
			}
			until := now.Add(transportProbeInterval)
			if lanes[2].nextProbeAt != until || mode == "Replace" && lanes[1].nextProbeAt != until {
				t.Fatal("the surviving group lost its primary cooldown")
			}
			if lanes[3].nextProbeAt != otherCooldown {
				t.Fatal("the departing primary changed another group's cooldown")
			}
			if scheduler.fillTransportProbe(lanes, preferred, now, 0) {
				t.Fatal("a sibling started discovery before primary reselection")
			}
		})
	}
}

func TestSchedulerFillTransportProbeStalledRepresentative(t *testing.T) {
	now := time.Unix(100, 0)
	first := schedulerLane(t, 1, 1, 10_000, defaultInitialRateBytesPerSecond)
	second := schedulerLane(t, 2, 1, 20_000, defaultInitialRateBytesPerSecond)
	primary := schedulerLane(t, 3, 2, 10_000, defaultInitialRateBytesPerSecond)
	lanes := map[protocol.LaneID]*scheduledLane{1: first, 2: second, 3: primary}
	for _, lane := range lanes {
		lane.rateObserved = false
		lane.lastProgressAt = now
		lane.registration.Store.now = func() time.Time { return now }
		t.Cleanup(lane.registration.Store.discard)
	}
	preferred := primary.registration.LaneID
	var scheduler Scheduler
	if !scheduler.fillTransportProbe(lanes, preferred, now, 0) || scheduler.lastProbeLane != first.registration.LaneID {
		t.Fatal("the lowest-RTT alternative did not start discovery")
	}
	takeOneTransmission(t, first.registration.Store)
	until := first.probeUntil
	now = now.Add(time.Second)
	scheduler.checkAbandonment(lanes, &preferred, now)
	if !first.degraded || !now.Before(until) {
		t.Fatal("the outstanding probe did not stall within the discovery period")
	}
	if scheduler.fillTransportProbe(lanes, preferred, now, 0) || !second.probeUntil.IsZero() {
		t.Fatal("an idle sibling started overlapping discovery while the representative was stalled")
	}
	if progressed, err := first.applyReport(protocol.LaneProgress{DataFrames: 1}, uint64(now.UnixMicro()), now); err != nil || !progressed {
		t.Fatalf("probe feedback = %t, %v", progressed, err)
	}
	if !scheduler.fillTransportProbe(lanes, preferred, now, 0) || first.probeUntil != until ||
		first.probeBytes != 2*protocol.CapacityProbeFrameSize || !second.probeUntil.IsZero() {
		t.Fatal("the recovered representative did not resume its original discovery period alone")
	}
}
