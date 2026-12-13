package relay

import (
	"testing"
	"time"
)

func TestScheduledLaneShouldRefreshTimingQuantizedQueue(t *testing.T) {
	for _, tt := range []struct {
		name          string
		rate          uint64
		rtt           uint64
		wantImmediate bool
	}{
		{name: "ExpectedSerialization", rate: 3400, rtt: 1_700_000},
		{name: "CapacityLossWithinQueueHorizon", rate: 3000, rtt: 1_700_000},
		{name: "FloorBelowTimeWindow", rate: 5000, rtt: 1_700_000},
		{name: "UnexplainedDelay", rate: 3400, rtt: 2_400_000, wantImmediate: true},
		{name: "CapacityLossAndUnexplainedDelay", rate: 3000, rtt: 2_600_000, wantImmediate: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lane := scheduledLane{
				rttMicros:        tt.rtt,
				minimumRTTMicros: 200_000,
				deliveryRate:     tt.rate,
				rateObserved:     true,
			}
			now := time.Unix(100, 0)
			if got := lane.shouldRefreshTiming(now, tt.rtt); got != tt.wantImmediate {
				t.Fatalf("immediate request = %t, want %t", got, tt.wantImmediate)
			}
			if tt.wantImmediate {
				return
			}
			if lane.ambiguousTimingSince != now || !lane.nextTimingRefresh.IsZero() {
				t.Fatal("expected serialization acquired a pause or consumed its request retry")
			}
			cost := time.Duration(lane.deliveryWindowHorizonMicros()+minimumDeliveryWindow*1_000_000/tt.rate+
				lane.deliveryFeedbackCycleMicros(lane.minimumRTTMicros)) * time.Microsecond
			due := now.Add(cost * measurementQuietRatio)
			if lane.shouldRefreshTiming(due.Add(-time.Nanosecond), tt.rtt) {
				t.Fatal("ambiguous calibration bypassed its estimated pause budget")
			}
			if !lane.shouldRefreshTiming(due, tt.rtt) {
				t.Fatal("byte-floor ambiguity permanently suppressed independent calibration")
			}
			lane.applyRoundTrip(200_000, true)
			if !lane.ambiguousTimingSince.IsZero() {
				t.Fatal("successful calibration retained an old ambiguous interval")
			}
		})
	}
}

func TestScheduledLaneCleanTimingResetsAmbiguity(t *testing.T) {
	lane := scheduledLane{
		rttMicros:        1_700_000,
		minimumRTTMicros: 200_000,
		deliveryRate:     3400,
		rateObserved:     true,
	}
	now := time.Unix(100, 0)
	if lane.shouldRefreshTiming(now, 1_700_000) || lane.ambiguousTimingSince != now {
		t.Fatal("expected queue did not start its calibration interval")
	}
	if lane.shouldRefreshTiming(now.Add(time.Hour), 200_000) || !lane.ambiguousTimingSince.IsZero() {
		t.Fatal("clean ordinary timing retained stale queue evidence or requested a pause")
	}
	next := now.Add(time.Hour + time.Second)
	if lane.shouldRefreshTiming(next, 1_700_000) || lane.ambiguousTimingSince != next {
		t.Fatal("a new burst reused an old ambiguous interval after natural queue relief")
	}
}

func TestScheduledLaneTimingIgnoresExpiredStartupPeak(t *testing.T) {
	lane := scheduledLane{
		rttMicros:        1_700_000,
		minimumRTTMicros: 200_000,
	}
	lane.updateDeliveryRate(deliverySample{bytes: 16_384, intervalMicros: 1_000_000}, 1_000_000)
	lane.updateDeliveryRate(deliverySample{bytes: 3400, intervalMicros: 1_000_000}, 3_000_000)
	if lane.deliveryRate != 3400 {
		t.Fatal("expired startup sample still controls committed flight credit")
	}
	if lane.shouldRefreshTiming(time.Unix(100, 0), 1_700_000) {
		t.Fatal("expired startup burst made an explainable narrow-link queue trigger immediate calibration")
	}
}
