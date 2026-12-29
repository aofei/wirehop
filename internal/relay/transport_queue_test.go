package relay

import (
	"math"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/packetqueue"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/retention"
	"github.com/aofei/wirehop/internal/wgpacket"
)

func TestTransportQueueControlDrop(t *testing.T) {
	backlog := func(bytes int) func() int {
		return func() int { return bytes }
	}

	t.Run("ReadBacklogAtTarget", func(t *testing.T) {
		lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
		now := time.Unix(100, 0)
		control := transportQueueControl{
			lane:       protocol.LaneGeneration{LaneID: 1, Generation: lane.registration.Generation},
			aboveSince: now.Add(-time.Second),
			lastDrop:   now.Add(-time.Millisecond),
			count:      1,
		}
		reads := 0
		readBacklog := func() int {
			reads++
			return 64 * 1024
		}
		queued := uint64(now.Add(-35*time.Millisecond + time.Microsecond).UnixMicro())
		if control.drop(now, queued, readBacklog, 1500, lane) || reads != 0 {
			t.Fatal("fresh packet needed a backlog check")
		}
		if control.count != 0 || !control.aboveSince.IsZero() || control.lastDequeue != now || control.packetBytes != 1500 {
			t.Fatal("fresh packet failed to reset congestion or record its service")
		}
		now = now.Add(time.Microsecond)
		if control.drop(now, queued, readBacklog, 1200, lane) || reads != 1 || control.aboveSince != now {
			t.Fatal("packet at the target delay did not begin observing the backlog")
		}
	})

	t.Run("FeedbackBurstAllowance", func(t *testing.T) {
		lane := schedulerLaneWithLimits(t, 1, 1, 300_000, 6_250_000,
			packetqueue.Limits{Packets: 65536, Bytes: 32 << 20})
		now := time.Unix(100, 0)
		control := transportQueueControl{
			lane:        protocol.LaneGeneration{LaneID: 1, Generation: lane.registration.Generation},
			aboveSince:  now.Add(-2 * time.Second),
			lastDequeue: now.Add(-time.Millisecond),
		}
		if control.drop(now, uint64(now.Add(-25*time.Millisecond).UnixMicro()), backlog(2<<20), 1500, lane) ||
			!control.aboveSince.IsZero() {
			t.Fatal("a normal feedback-paced burst inherited persistent congestion")
		}
	})

	t.Run("StartupFlightCanDrain", func(t *testing.T) {
		lane := schedulerLaneWithLimits(t, 1, 1, 300_000, 6_250_000,
			packetqueue.Limits{Packets: 65536, Bytes: 32 << 20})
		var control transportQueueControl
		start := time.Unix(100, 0)
		for step := range 13 {
			now := start.Add(time.Duration(step) * 100 * time.Millisecond)
			if control.drop(now, uint64(start.Add(-20*time.Millisecond).UnixMicro()), backlog(2<<20), 1500, lane) {
				t.Fatal("a startup burst was dropped before the modeled committed flight could drain")
			}
		}
		now := start.Add(1250 * time.Millisecond)
		if control.drop(now, uint64(now.UnixMicro()), backlog(0), 1500, lane) || !control.aboveSince.IsZero() {
			t.Fatal("a drained startup burst left a congestion episode")
		}
	})

	t.Run("CompressedBurst", func(t *testing.T) {
		lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
		var control transportQueueControl
		start := time.Unix(100, 0)
		// The head stays old for a full interval, but these packets came from one short burst.
		for step := range 21 {
			now := start.Add(time.Duration(step) * 10 * time.Millisecond)
			arrival := start.Add(-50*time.Millisecond + time.Duration(step)*time.Millisecond)
			if control.drop(now, uint64(arrival.UnixMicro()), backlog(64*1024), 1500, lane) {
				t.Fatal("a compressed burst looked like sustained arrivals")
			}
		}
		now := start.Add(210 * time.Millisecond)
		if control.drop(now, uint64(now.UnixMicro()), backlog(0), 1500, lane) || !control.aboveSince.IsZero() {
			t.Fatal("a drained burst left a congestion episode")
		}
	})

	t.Run("ShallowHeadBetweenDeepBursts", func(t *testing.T) {
		lane := schedulerLane(t, 1, 1, 100_000, 2_500_000)
		lane.minimumRTTMicros = 10_000
		lane.latestRTTMicros = 120_000
		var control transportQueueControl
		start := time.Unix(100, 0)
		signal := func(elapsed, age time.Duration) bool {
			now := start.Add(elapsed)
			return control.drop(now, uint64(now.Add(-age).UnixMicro()), backlog(64*1024), 1500, lane)
		}
		// At 100 ms the head is still above the unloaded target but below one operating
		// feedback cycle. Only arrivals from that head onward can establish a deep queue.
		if signal(0, 150*time.Millisecond) || signal(100*time.Millisecond, 50*time.Millisecond) ||
			signal(240*time.Millisecond, 150*time.Millisecond) ||
			signal(440*time.Millisecond-time.Microsecond, 150*time.Millisecond) {
			t.Fatal("two separate bursts looked like one sustained deep queue")
		}
		if !signal(440*time.Millisecond, 150*time.Millisecond) {
			t.Fatal("a full interval of deep arrivals did not trigger a signal")
		}
	})

	for _, tt := range []struct {
		name   string
		latest uint64
	}{
		{name: "UnresponsiveOverload"},
		{name: "FasterServiceDuringBurst", latest: 1_200_000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
			lane.latestRTTMicros = tt.latest
			var control transportQueueControl
			start := time.Unix(100, 0)
			arrival := uint64(start.Add(-50 * time.Millisecond).UnixMicro())
			// Under heavy overload the head's arrival timestamp can advance arbitrarily slowly.
			for step := range 28 {
				now := start.Add(time.Duration(step) * 10 * time.Millisecond)
				if control.drop(now, arrival, backlog(64*1024), 1500, lane) {
					t.Fatal("did not allow a full extra interval for one burst")
				}
				lane.latestRTTMicros = 10_000
			}
			if !control.drop(start.Add(280*time.Millisecond), arrival, backlog(64*1024), 1500, lane) {
				t.Fatal("slow service indefinitely deferred persistent congestion")
			}
		})
	}

	t.Run("PersistentCongestionAndQueueDrain", func(t *testing.T) {
		lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
		var control transportQueueControl
		start := time.Unix(100, 0)
		for step := range 51 {
			now := start.Add(time.Duration(step) * 10 * time.Millisecond)
			dropped := control.drop(now, uint64(now.Add(-50*time.Millisecond).UnixMicro()), backlog(64*1024), 1500, lane)
			if step < 14 && dropped || step == 14 && !dropped {
				t.Fatalf("step %d dropped = %t", step, dropped)
			}
		}
		if control.count < 3 {
			t.Fatal("persistent congestion did not increase the signaling rate")
		}
		now := start.Add(510 * time.Millisecond)
		if control.drop(now, uint64(start.UnixMicro()), backlog(minimumDeliveryWindow), 1500, lane) {
			t.Fatal("queue control consumed the final useful backlog")
		}
		if !control.aboveSince.IsZero() || control.count != 0 {
			t.Fatal("draining the queue retained congestion state")
		}
		if control.drop(now.Add(time.Millisecond), uint64(start.UnixMicro()), backlog(64*1024), 1500, lane) {
			t.Fatal("a fresh burst inherited the previous congestion episode")
		}
	})

	for _, tt := range []struct {
		name         string
		latest, next uint64
		age          time.Duration
		first        time.Duration
		repeat       time.Duration
	}{
		{
			name:   "SlowerSampleDuringFeedback",
			next:   1_200_000,
			age:    50 * time.Millisecond,
			first:  140 * time.Millisecond,
			repeat: 2400 * time.Millisecond,
		},
		{
			name:   "BacklogPredatesFeedback",
			age:    200 * time.Millisecond,
			first:  140 * time.Millisecond,
			repeat: 235 * time.Millisecond,
		},
		{
			name:   "FasterSampleDuringFeedback",
			latest: 200_000,
			next:   10_000,
			age:    50 * time.Millisecond,
			first:  400 * time.Millisecond,
			repeat: 400 * time.Millisecond,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
			lane.latestRTTMicros = tt.latest
			var control transportQueueControl
			now := time.Unix(100, 0)
			signal := func(elapsed time.Duration) bool {
				at := now.Add(elapsed)
				return control.drop(at, uint64(at.Add(-tt.age).UnixMicro()), backlog(64*1024), 1500, lane)
			}
			if signal(0) || !signal(tt.first) {
				t.Fatal("missing first congestion signal")
			}
			now = now.Add(tt.first)
			lane.latestRTTMicros = tt.next
			for elapsed := 100 * time.Millisecond; elapsed < tt.repeat; elapsed += 100 * time.Millisecond {
				if signal(elapsed) {
					t.Fatalf("repeated congestion signal after only %v", elapsed)
				}
			}
			if signal(tt.repeat-time.Microsecond) || !signal(tt.repeat) {
				t.Fatal("did not allow the previous signal's full feedback time")
			}
		})
	}

	for _, reset := range []string{"FreshHead", "DrainedBacklog", "NewGeneration"} {
		t.Run("FeedbackAfter"+reset, func(t *testing.T) {
			lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
			var control transportQueueControl
			now := time.Unix(100, 0)
			signal := func(offset, age time.Duration, bytes int) bool {
				at := now.Add(offset)
				return control.drop(at, uint64(at.Add(-age).UnixMicro()), backlog(bytes), 1500, lane)
			}
			const depth = 64 * 1024
			if signal(-140*time.Millisecond, 400*time.Millisecond, depth) || !signal(0, 400*time.Millisecond, depth) {
				t.Fatal("missing signal with a 435 ms feedback interval")
			}
			switch reset {
			case "FreshHead":
				signal(10*time.Millisecond, 5*time.Millisecond, depth)
			case "DrainedBacklog":
				signal(10*time.Millisecond, 400*time.Millisecond, 0)
			case "NewGeneration":
				lane.registration.Generation++
			}
			if signal(70*time.Millisecond, 50*time.Millisecond, depth) || control.count != 0 {
				t.Fatal("a new episode inherited congestion acceleration")
			}
			// A new generation needs only its own observation interval. On the same generation
			// the sender still needs time to respond to the previous signal.
			next := 435 * time.Millisecond
			if reset == "NewGeneration" {
				next = 210 * time.Millisecond
			}
			for offset := 210 * time.Millisecond; offset < next; offset += 140 * time.Millisecond {
				if signal(offset, 50*time.Millisecond, depth) {
					t.Fatalf("premature signal at %v", offset)
				}
			}
			if signal(next-time.Microsecond, 50*time.Millisecond, depth) ||
				!signal(next, 50*time.Millisecond, depth) || control.count != 1 {
				t.Fatalf("new episode did not start signaling after %v", next)
			}
		})
	}

	t.Run("QueueReliefDuringAcceleration", func(t *testing.T) {
		lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
		var control transportQueueControl
		start := time.Unix(100, 0)
		signal := func(elapsed, age time.Duration) bool {
			now := start.Add(elapsed)
			return control.drop(now, uint64(now.Add(-age).UnixMicro()), backlog(256*1024), 1500, lane)
		}
		// The 140 ms observation interval is shorter than the 300 ms queue plus a 35 ms feedback cycle.
		const steady = 300 * time.Millisecond
		for _, step := range []int{0, 140, 280, 420, 475, 615, 755} {
			if signal(time.Duration(step)*time.Millisecond, steady) != (step == 140 || step == 475) {
				t.Fatalf("unexpected signal decision at %d ms", step)
			}
		}
		// The next head arrived exactly one feedback cycle after the second discard. Its wait has already
		// fallen by one target, so using the accelerated interval would signal again as the queue drains.
		const reduced = steady - 35*time.Millisecond
		// One microsecond less relief still permits acceleration at the same arrival time.
		near := control
		now := start.Add(775*time.Millisecond + time.Microsecond)
		if !near.drop(now, uint64(start.Add(510*time.Millisecond).UnixMicro()), backlog(256*1024), 1500, lane) {
			t.Fatal("a smaller delay change suppressed acceleration")
		}
		if signal(775*time.Millisecond, reduced) || signal(810*time.Millisecond-time.Microsecond, reduced) {
			t.Fatal("a draining queue accelerated the next signal")
		}
		if !signal(810*time.Millisecond, reduced) || control.count != 3 {
			t.Fatal("a declining but persistent queue lost its full-interval signal")
		}
	})

	t.Run("DelayedServiceDoesNotBunchSignals", func(t *testing.T) {
		lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
		var control transportQueueControl
		now := time.Unix(100, 0)
		signal := func() bool {
			return control.drop(now, uint64(now.Add(-50*time.Millisecond).UnixMicro()), backlog(64*1024), 1500, lane)
		}
		if signal() {
			t.Fatal("unexpected initial congestion signal")
		}
		// Service once per feedback interval reaches the queue just after each accelerated deadline.
		for range 4 {
			now = now.Add(140 * time.Millisecond)
			if !signal() {
				t.Fatal("missing congestion signal at service")
			}
		}
		if signal() {
			t.Fatal("delayed service discarded two consecutive packets in the same burst")
		}
		now = now.Add(70 * time.Millisecond)
		if control.drop(now, uint64(now.Add(-70*time.Millisecond).UnixMicro()), backlog(64*1024), 1500, lane) {
			t.Fatal("a packet already in the queue accelerated the next signal")
		}
		if signal() {
			t.Fatal("an arrival before the sender could respond accelerated the next signal")
		}
		if !control.drop(now, uint64(now.Add(-35*time.Millisecond).UnixMicro()), backlog(64*1024), 1500, lane) {
			t.Fatal("persistent congestion lost its inverse-square-root acceleration")
		}
		now = now.Add(140 * time.Millisecond)
		if !control.drop(now, uint64(now.Add(-150*time.Millisecond).UnixMicro()), backlog(64*1024), 1500, lane) {
			t.Fatal("slowly advancing arrivals suppressed the next full-interval signal")
		}
	})

	for _, tt := range []struct {
		name           string
		previous, next uint64
	}{
		{name: "FasterFeedbackDuringAcceleration", previous: 40_000, next: 10_000},
		{name: "SlowerFeedbackDuringAcceleration", previous: 10_000, next: 40_000},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
			lane.latestRTTMicros = tt.previous
			var control transportQueueControl
			now := time.Unix(100, 0)
			signal := func(age time.Duration) bool {
				return control.drop(now, uint64(now.Add(-age).UnixMicro()), backlog(64*1024), 1500, lane)
			}
			if signal(50 * time.Millisecond) {
				t.Fatal("unexpected initial congestion signal")
			}
			for range 2 {
				now = now.Add(140 * time.Millisecond)
				if !signal(50 * time.Millisecond) {
					t.Fatal("missing full-interval congestion signal")
				}
			}
			// After two signals the accelerated interval is just under 100 ms. Two heads
			// straddle the end of the longer feedback cycle, 65 ms after the last signal.
			lane.latestRTTMicros = tt.next
			now = now.Add(100 * time.Millisecond)
			if signal(35*time.Millisecond+time.Microsecond) || !signal(35*time.Millisecond) {
				t.Fatal("acceleration did not respect both feedback estimates")
			}
		})
	}

	for _, tt := range []struct {
		name     string
		rtt      uint64
		minimum  uint64
		latest   uint64
		rate     uint64
		frame    uint64
		age      time.Duration
		interval time.Duration
		backlog  int
	}{
		{
			name:     "ShortPath",
			rtt:      10_000,
			rate:     1_250_000,
			frame:    1500,
			age:      50 * time.Millisecond,
			interval: 140 * time.Millisecond,
			backlog:  64 * 1024,
		},
		{
			name:     "HighRTT",
			rtt:      1_200_000,
			rate:     2_500_000,
			frame:    1500,
			age:      2 * time.Second,
			interval: 4900 * time.Millisecond,
			backlog:  64 * 1024,
		},
		{
			name:     "ShallowQueueDuringRTTIncrease",
			rtt:      110_000,
			minimum:  11_000,
			latest:   194_000,
			rate:     2_000_000,
			frame:    1500,
			age:      50 * time.Millisecond,
			interval: 776 * time.Millisecond,
			backlog:  64 * 1024,
		},
		{
			name:     "DeepQueueDuringRTTIncrease",
			rtt:      110_000,
			minimum:  11_000,
			latest:   194_000,
			rate:     2_000_000,
			frame:    1500,
			age:      135 * time.Millisecond,
			interval: 388 * time.Millisecond,
			backlog:  64 * 1024,
		},
		{
			name:     "RecentDelayIncrease",
			rtt:      10_000,
			latest:   1_200_000,
			rate:     2_500_000,
			frame:    1500,
			age:      50 * time.Millisecond,
			interval: 2400 * time.Millisecond,
			backlog:  64 * 1024,
		},
		{
			name:     "Slow32Kbit",
			rtt:      10_000,
			rate:     4000,
			frame:    1500,
			age:      time.Second,
			interval: 1500 * time.Millisecond,
			backlog:  64 * 1024,
		},
		{
			name:     "JumboSerialization",
			rtt:      10_000,
			rate:     4000,
			frame:    64_000,
			age:      40 * time.Second,
			interval: 64 * time.Second,
			backlog:  128 * 1024,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lane := schedulerLane(t, 1, 1, tt.rtt, tt.rate)
			lane.minimumRTTMicros = tt.minimum
			lane.latestRTTMicros = tt.latest
			var control transportQueueControl
			start := time.Unix(100, 0)
			for step := range 100 {
				now := start.Add(tt.interval * time.Duration(step) / 100)
				if control.drop(now, uint64(now.Add(-tt.age).UnixMicro()), backlog(tt.backlog), tt.frame, lane) {
					t.Fatalf("transient queue dropped at step %d", step)
				}
			}
			now := start.Add(tt.interval)
			if !control.drop(now, uint64(now.Add(-tt.age).UnixMicro()), backlog(tt.backlog), tt.frame, lane) {
				t.Fatal("persistent congestion did not signal at the interval boundary")
			}
		})
	}

	for _, change := range []string{
		"Generation", "Lane", "ServiceInterruption", "FreshHead", "MissingTimestamp", "ReversedTimestamp",
	} {
		t.Run(change, func(t *testing.T) {
			lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
			var control transportQueueControl
			start := time.Unix(100, 0)
			control.drop(start, uint64(start.Add(-50*time.Millisecond).UnixMicro()), backlog(64*1024), 1500, lane)
			now := start.Add(140 * time.Millisecond)
			queued := uint64(now.Add(-50 * time.Millisecond).UnixMicro())
			switch change {
			case "Generation":
				lane.registration.Generation++
			case "Lane":
				lane.registration.LaneID++
			case "ServiceInterruption":
				now = now.Add(time.Microsecond)
			case "FreshHead":
				queued = uint64(now.UnixMicro())
			case "MissingTimestamp":
				queued = 0
			case "ReversedTimestamp":
				queued = uint64(now.Add(time.Microsecond).UnixMicro())
			}
			if control.drop(now, queued, backlog(64*1024), 1500, lane) {
				t.Fatal("changed service or a fresh head inherited a congestion drop")
			}
		})
	}

	t.Run("SaturatedRTT", func(t *testing.T) {
		lane := schedulerLane(t, 1, 1, math.MaxUint64, 1_250_000)
		var control transportQueueControl
		now := time.Unix(100, 0)
		control.drop(now, uint64(now.Add(-20*time.Millisecond).UnixMicro()), backlog(64*1024), 1500, lane)
		if control.drop(now.Add(time.Hour), uint64(now.UnixMicro()), backlog(64*1024), 1500, lane) {
			t.Fatal("RTT overflow fabricated a short congestion interval")
		}
	})

	for _, scenario := range []string{"RTTIncrease", "CapacityDecrease"} {
		t.Run(scenario, func(t *testing.T) {
			lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
			var control transportQueueControl
			start := time.Unix(100, 0)
			queued := uint64(start.Add(-2 * time.Second).UnixMicro())
			control.drop(start, queued, backlog(64*1024), 1500, lane)
			interval := 2400 * time.Millisecond
			if scenario == "RTTIncrease" {
				lane.latestRTTMicros = 1_200_000
			} else {
				lane.deliveryRate = 4000
				interval = 1500 * time.Millisecond
			}
			if control.drop(start.Add(100*time.Millisecond), queued, backlog(64*1024), 1500, lane) {
				t.Fatal("changed path used the previous shorter congestion interval")
			}
			if !control.drop(start.Add(interval), queued, backlog(64*1024), 1500, lane) {
				t.Fatal("changed path permanently deferred persistent congestion")
			}
		})
	}
}

func TestSchedulerScheduleTransportQueue(t *testing.T) {
	for _, scenario := range []string{"Congestion", "Control", "InitialKeepalive", "Paused", "NoLaneCredit", "Untimed"} {
		t.Run(scenario, func(t *testing.T) {
			now := time.Unix(100, 0)
			budget, err := retention.NewBudget(retention.Limits{Packets: 64, Bytes: 1 << 20})
			if err != nil {
				t.Fatal(err)
			}
			queue, err := packetqueue.NewWithBudget[Packet](packetqueue.Limits{Packets: 32, Bytes: 64 * 1024},
				budget, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			defer queue.Close()
			store, err := NewTransmissionStoreWithBudget(packetqueue.Limits{Packets: 32, Bytes: 64 * 1024},
				budget, func() time.Time { return now })
			if err != nil {
				t.Fatal(err)
			}
			defer func() { releaseTransmissions(store.drain()) }()
			lane := &scheduledLane{
				registration: schedulerRegistration(1, 1, store),
				rttMicros:    10_000,
				deliveryRate: 1_250_000,
				rateObserved: true,
			}
			scheduler := Scheduler{
				ingress:  queue,
				packetID: 7,
				transportQueue: transportQueueControl{
					lane:               protocol.LaneGeneration{LaneID: 1, Generation: lane.registration.Generation},
					aboveSince:         now.Add(-140 * time.Millisecond),
					initialInterval:    140 * time.Millisecond,
					arrivalStartMicros: uint64(now.Add(-190 * time.Millisecond).UnixMicro()),
					lastDequeue:        now.Add(-time.Millisecond),
				},
			}
			kind, size := wgpacket.TransportData, 1400
			preferred := protocol.LaneID(1)
			switch scenario {
			case "Control":
				kind, size = wgpacket.CookieReply, 64
			case "InitialKeepalive":
				size, preferred = wgpacket.TransportKeepaliveLength, 0
			case "Paused":
				scheduler.measurementStarted = now
				scheduler.measurementQuiet = true
				store.beginMeasurementPause()
			case "NoLaneCredit":
				store.limits.Packets = 1
				if err := store.push(schedulerTransmission(1, wgpacket.TransportData, now.Add(time.Second))); err != nil {
					t.Fatal(err)
				}
			}
			pending := ingressProbeItem(kind, size, now.Add(5*time.Second))
			pending.Value.queuedMicros = uint64(now.Add(-50 * time.Millisecond).UnixMicro())
			if scenario == "Untimed" {
				pending.Value.queuedMicros = 0
			}
			if err := queue.Push(pending); err != nil {
				t.Fatal(err)
			}
			if err := queue.TryPop(&pending, now); err != nil {
				t.Fatal(err)
			}
			for range 6 {
				if err := queue.Push(ingressProbeItem(wgpacket.TransportData, 1400, now.Add(time.Second))); err != nil {
					t.Fatal(err)
				}
			}
			before := budget.Usage()
			progress, err := scheduler.schedule(map[protocol.LaneID]*scheduledLane{1: lane}, &preferred, &pending, now)
			if err != nil || progress != (scenario != "NoLaneCredit") {
				t.Fatalf("schedule = %t, %v", progress, err)
			}
			if scenario == "Congestion" {
				want := retention.Usage{Packets: before.Packets - 1, Bytes: before.Bytes - size}
				if scheduler.packetID != 7 || budget.Usage() != want {
					t.Fatal("congestion drop consumed an identity or retained the packet's reservation")
				}
			} else if scenario == "NoLaneCredit" {
				if scheduler.packetID != 7 || budget.Usage() != before || len(pending.Value.Payload) == 0 {
					t.Fatal("blocked admission dropped the pending packet")
				}
			} else if scheduler.packetID != 8 {
				t.Fatal("exempt or untimed traffic was dropped")
			}
			pending.Release()
			releaseTransmissions(store.drain())
			queue.Close()
			if budget.Usage() != (retention.Usage{}) {
				t.Fatal("queue congestion handling leaked aggregate ownership")
			}
		})
	}
}

func TestSchedulerUpdateMeasurementDrainResetsCongestion(t *testing.T) {
	now := time.Now()
	lane := schedulerLane(t, 1, 1, 10_000, 1_250_000)
	lane.registration.Store.now = func() time.Time { return now }
	drain := &measurementDrain{
		ctx: t.Context(),
		target: protocol.LaneGeneration{
			LaneID:     1,
			Generation: lane.registration.Generation,
		},
		ready: make(chan struct{}),
	}
	ingress, err := packetqueue.New[Packet](packetqueue.Limits{Packets: 8, Bytes: 8192})
	if err != nil {
		t.Fatal(err)
	}
	defer ingress.Close()
	scheduler := Scheduler{
		input:   &Ingress{queue: ingress},
		ingress: ingress,
		transportQueue: transportQueueControl{
			aboveSince: now.Add(-time.Second),
			lastDrop:   now,
			count:      100,
		},
		measurementDrain: drain,
	}
	scheduler.updateMeasurementDrain(map[protocol.LaneID]*scheduledLane{1: lane}, false)
	if scheduler.measurementTimer != nil {
		scheduler.measurementTimer.Stop()
	}
	if scheduler.measurementStarted.IsZero() || scheduler.transportQueue != (transportQueueControl{}) {
		t.Fatal("starting a timing pause retained congestion from before the pause")
	}
}
