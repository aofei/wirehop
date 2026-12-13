package relay

import (
	"math"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/packetqueue"
)

func TestScheduledLaneShouldRefreshTimingObservedCycle(t *testing.T) {
	t.Run("NormalStartupQueueWithinCredit", func(t *testing.T) {
		lane := scheduledLane{
			rttMicros:        400_000,
			minimumRTTMicros: 300_000,
			deliveryRate:     1_000_000,
			rateObserved:     true,
		}
		request := lane.shouldRefreshTiming(time.Unix(100, 0), lane.rttMicros)
		if horizon := lane.deliveryWindowHorizonMicros(); horizon != 1_300_000 || request {
			t.Fatalf("startup horizon = %d, request = %t", horizon, request)
		}
	})

	t.Run("DelayStepFirstEWMARequests", func(t *testing.T) {
		lane := scheduledLane{
			rttMicros:        10_000,
			minimumRTTMicros: 10_000,
			deliveryRate:     1_000_000,
			rateObserved:     true,
			rttObserved:      true,
		}
		roundTrip := lane.applyTiming(clockmap.Sample{LocalReceiveMicros: 1_200_000}, false)
		request := lane.shouldRefreshTiming(time.Unix(100, 0), roundTrip)
		if lane.rttMicros != 158_750 || lane.minimumRTTMicros != 10_000 || !request {
			t.Fatalf("first step: RTT = %d, minimum = %d, request = %t", lane.rttMicros, lane.minimumRTTMicros, request)
		}
	})

	t.Run("SamplingAllowanceDelaysButCannotMaskCalibration", func(t *testing.T) {
		lane := schedulerLaneWithLimits(t, 1, 1, 1_200_000, 3863,
			packetqueue.Limits{Packets: 65536, Bytes: 32 << 20})
		lane.minimumRTTMicros = 10_000
		lane.feedbackDelayMicros = 5000
		window := lane.deliveryWindowBytes()
		if window != 4636 {
			t.Fatal("low-rate delivery window lost its sampling allowance")
		}
		now := time.Unix(100, 0)
		if lane.shouldRefreshTiming(now, lane.rttMicros) || lane.deliveryWindowHorizonMicros() != 140_000 {
			t.Fatal("byte sampling allowance did not delay an explainable loaded RTT")
		}
		if !lane.shouldRefreshTiming(now.Add(measurementPauseLimit*measurementQuietRatio), lane.rttMicros) {
			t.Fatal("byte sampling allowance permanently hid independent calibration")
		}
	})

	t.Run("FeedbackDelayChangesGateForNewOrdinarySamples", func(t *testing.T) {
		lane := scheduledLane{
			rttMicros:           1_200_000,
			minimumRTTMicros:    10_000,
			feedbackDelayMicros: 500_000,
			deliveryRate:        1_000_000,
			rateObserved:        true,
		}
		now := time.Unix(100, 0)
		// Each check follows a new ordinary sample. A report-delay change alone cannot request a proof.
		roundTrip := lane.applyTiming(clockmap.Sample{LocalReceiveMicros: 1_200_000}, false)
		if lane.shouldRefreshTiming(now, roundTrip) || lane.deliveryWindowHorizonMicros() != 2_120_000 {
			t.Fatal("refresh ignored the existing return-feedback credit")
		}
		lane.feedbackDelayMicros = 0
		roundTrip = lane.applyTiming(clockmap.Sample{LocalReceiveMicros: 1_200_000}, false)
		if !lane.shouldRefreshTiming(now, roundTrip) {
			t.Fatal("smaller feedback horizon did not admit the changed timing request")
		}
	})

	t.Run("ObservedCycleEqualitySuppressed", func(t *testing.T) {
		lane := scheduledLane{
			rttMicros:        115_000,
			minimumRTTMicros: 10_000,
			deliveryRate:     1_000_000,
			rateObserved:     true,
		}
		now := time.Unix(100, 0)
		if lane.shouldRefreshTiming(now, lane.rttMicros) {
			t.Fatal("observed feedback cycle equal to the horizon requested a proof")
		}
		lane.rttMicros++
		if lane.shouldRefreshTiming(now, lane.rttMicros) || lane.ambiguousTimingSince.IsZero() {
			t.Fatal("one microsecond beyond the time window bypassed full-flight serialization")
		}
		// The 144096-byte window takes 144096 microseconds, plus a 35000-microsecond unloaded cycle.
		lane.rttMicros = 154_096
		if lane.shouldRefreshTiming(now, lane.rttMicros) {
			t.Fatal("equality with the complete loaded-cycle estimate requested a proof")
		}
		lane.rttMicros++
		if !lane.shouldRefreshTiming(now, lane.rttMicros) {
			t.Fatal("strictly unexplained loaded-cycle growth did not request a proof")
		}
	})

	t.Run("SaturatedHorizonCannotWrap", func(t *testing.T) {
		for _, feedback := range []uint64{0, math.MaxUint64} {
			lane := scheduledLane{
				rttMicros:           math.MaxUint64,
				minimumRTTMicros:    math.MaxUint64 / 4,
				feedbackDelayMicros: feedback,
				deliveryRate:        1,
				rateObserved:        true,
			}
			if lane.shouldRefreshTiming(time.Unix(100, 0), lane.rttMicros) || lane.deliveryWindowHorizonMicros() != math.MaxUint64 {
				t.Fatal("overflow fabricated a horizon crossing")
			}
		}
	})

	t.Run("FailedRetryAndSuccessfulReference", func(t *testing.T) {
		lane := scheduledLane{
			rttMicros:        600_000,
			minimumRTTMicros: 10_000,
			deliveryRate:     1_000_000,
			rateObserved:     true,
			rttObserved:      true,
		}
		now := time.Unix(100, 0)
		if !lane.shouldRefreshTiming(now, lane.rttMicros) {
			t.Fatal("initial timing step did not request a proof")
		}
		if lane.shouldRefreshTiming(now.Add(time.Second-time.Nanosecond), lane.rttMicros) || lane.timingReferenceRate != 0 || lane.timingReferenceRTT != 0 {
			t.Fatal("unsuccessful request changed reference state or bypassed retry")
		}
		if !lane.shouldRefreshTiming(now.Add(time.Second), lane.rttMicros) {
			t.Fatal("unsuccessful request did not retry at one second")
		}
		lane.applyRoundTrip(600_000, true)
		if lane.shouldRefreshTiming(now.Add(2*time.Second), lane.rttMicros) || lane.minimumRTTMicros != 600_000 || lane.timingReferenceRTT != 600_000 ||
			lane.timingReferenceRate != 1_000_000 {
			t.Fatal("successful proof did not restore the existing reference contract")
		}
	})
}

func TestSchedulerApplyEventInvalidTimingDuringCooldown(t *testing.T) {
	for _, tt := range []struct {
		name  string
		event schedulerEvent
	}{
		{
			name: "ReversedLocalClock",
			event: schedulerEvent{
				kind:       schedulerTiming,
				laneID:     1,
				generation: 1,
				timing:     clockmap.Sample{LocalSendMicros: 2, LocalReceiveMicros: 1},
			},
		},
		{
			name: "ReversedRemoteClock",
			event: schedulerEvent{
				kind:       schedulerTiming,
				laneID:     1,
				generation: 1,
				timing:     clockmap.Sample{RemoteReceiveMicros: 2, RemoteSendMicros: 1, LocalReceiveMicros: 10},
			},
		},
		{
			name: "NegativeAdjustedRTT",
			event: schedulerEvent{
				kind:       schedulerTiming,
				laneID:     1,
				generation: 1,
				timing:     clockmap.Sample{RemoteSendMicros: 11, LocalReceiveMicros: 10},
			},
		},
		{
			name: "StaleTimingGeneration",
			event: schedulerEvent{
				kind:       schedulerTiming,
				laneID:     1,
				generation: 2,
				timing:     clockmap.Sample{LocalReceiveMicros: 600_000},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFreshTimingFixture(t, 100_000)
			lane := f.lane
			lane.timingReferenceRTT = 100_000
			lane.timingReferenceRate = 1_000_000
			lane.nextTimingRefresh = f.now.Add(time.Second)
			f.apply(tt.event)
			if lane.minimumRTTMicros != 10_000 || lane.rttMicros != 100_000 || lane.timingReferenceRTT != 100_000 ||
				lane.timingReferenceRate != 1_000_000 || !lane.nextTimingRefresh.Equal(f.now.Add(time.Second)) || f.calls != 0 {
				t.Fatal("invalid or stale sample changed timing, references, retry, or requests")
			}
		})
	}
}

func TestScheduledLaneShouldRefreshTimingIncludesReportWait(t *testing.T) {
	lane := scheduledLane{
		rttMicros:        179_096,
		minimumRTTMicros: 10_000,
		deliveryRate:     1_000_000,
		rateObserved:     true,
	}
	if !lane.shouldRefreshTiming(time.Unix(100, 0), lane.rttMicros) {
		t.Fatal("RTT equal to the modeled loaded-cycle horizon hid the additional report wait")
	}
}

func TestScheduledLaneDeliveryWindowHorizonBoundaries(t *testing.T) {
	const maximum = 32 << 20
	for _, tt := range []struct {
		name     string
		minimum  uint64
		rtt      uint64
		feedback uint64
		rate     uint64
		horizon  uint64
		window   uint64
	}{
		{name: "MinimumFeedback", minimum: 10_000, rtt: 300_000, rate: 1_000_000, horizon: 140_000, window: 144_096},
		{name: "UnknownMinimumUsesOperatingRTT", rtt: 300_000, rate: 1_000_000, horizon: 1_300_000, window: 1_304_096},
		{name: "RoutedFeedbackDominates", minimum: 10_000, feedback: 500_000, rate: 1_000_000, horizon: 2_120_000, window: 2_124_096},
		{name: "ZeroRateKeepsSamplingAllowance", minimum: 10_000, horizon: 140_000, window: 4096},
		{name: "LastRepresentableHorizon", minimum: math.MaxUint64/4 - 25_000, horizon: math.MaxUint64 - 3, window: 4096},
		{name: "FirstOverflowingHorizon", minimum: math.MaxUint64/4 - 24_999, horizon: math.MaxUint64, window: maximum},
		{name: "FeedbackAdditionSaturates", minimum: 2, feedback: math.MaxUint64, horizon: math.MaxUint64, window: maximum},
		{name: "ReportWaitAdditionSaturates", minimum: math.MaxUint64 - 1, horizon: math.MaxUint64, window: maximum},
		{name: "LastSafeByteProduct", rate: math.MaxUint64 / 100_000, horizon: 100_000, window: maximum},
		{name: "FirstOverflowingByteProduct", rate: math.MaxUint64/100_000 + 1, horizon: 100_000, window: maximum},
	} {
		t.Run(tt.name, func(t *testing.T) {
			lane := scheduledLane{
				registration: LaneRegistration{
					Store: &TransmissionStore{
						limits: packetqueue.Limits{Packets: 1, Bytes: maximum},
					},
				},
				rttMicros:           tt.rtt,
				minimumRTTMicros:    tt.minimum,
				feedbackDelayMicros: tt.feedback,
				deliveryRate:        tt.rate,
				rateObserved:        true,
			}
			if got := lane.deliveryWindowHorizonMicros(); got != tt.horizon {
				t.Fatalf("feedback horizon = %d, want %d", got, tt.horizon)
			}
			if got := lane.deliveryWindowBytes(); got != tt.window {
				t.Fatalf("bounded delivery window = %d, want %d", got, tt.window)
			}
		})
	}
}
