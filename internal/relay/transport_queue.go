package relay

import (
	"math"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
)

// transportQueueControl signals persistent ingress congestion while retaining room for transient bursts.
type transportQueueControl struct {
	lane        protocol.LaneGeneration
	packetBytes uint64
	lastDequeue time.Time

	aboveSince         time.Time
	initialInterval    time.Duration
	arrivalStartMicros uint64

	lastDrop           time.Time
	dropIntervalMicros uint64
	dropFeedbackMicros uint64
	dropAgeMicros      uint64
	count              uint64
}

// drop distinguishes sustained queue delay from a burst using a CoDel-style interval and inverse-square-root control.
// The target permits feedback-paced bursts. The observation interval covers a complete feedback flight, two operating
// RTTs, and two delay targets.
func (q *transportQueueControl) drop(now time.Time, queuedMicros uint64, backlog func() int, frameBytes uint64,
	lane *scheduledLane) bool {
	identity := protocol.LaneGeneration{LaneID: lane.registration.LaneID, Generation: lane.registration.Generation}
	if q.lane != identity {
		*q = transportQueueControl{lane: identity}
	}
	q.packetBytes = max(q.packetBytes, frameBytes)
	lastDequeue := q.lastDequeue
	q.lastDequeue = now
	target := max(lane.deliveryFeedbackCycleMicros(lane.unloadedRTTMicros()), 2*q.packetBytes*1_000_000/lane.deliveryRate)
	// Fresh packets need neither a second ingress lock nor a congestion interval.
	at := uint64(now.UnixMicro())
	if queuedMicros == 0 || at < queuedMicros || at-queuedMicros < target ||
		uint64(backlog()) <= max(q.packetBytes, minimumDeliveryWindow) {
		q.aboveSince = time.Time{}
		q.count = 0
		return false
	}
	rtt := max(lane.rttMicros, lane.latestRTTMicros)
	intervalMicros := max(uint64(100_000), lane.deliveryWindowHorizonMicros(),
		saturatingAdd(rtt, rtt), saturatingAdd(target, target))
	interval := time.Duration(min(intervalMicros, uint64(math.MaxInt64/int64(time.Microsecond)))) * time.Microsecond
	if q.aboveSince.IsZero() || !lastDequeue.IsZero() && now.Sub(lastDequeue) > interval {
		q.aboveSince = now
		q.initialInterval = interval
		q.arrivalStartMicros = queuedMicros
		q.count = 0
		return false
	}
	age := at - queuedMicros
	elapsed := now.Sub(q.aboveSince)
	if q.count == 0 {
		// A head shallower than one operating feedback cycle separates two bursts. Restart
		// the arrival span without extending the time allowed above the unloaded target.
		if age < lane.deliveryFeedbackCycleMicros(lane.rttMicros) {
			q.arrivalStartMicros = queuedMicros
		}
		// Slow service can stretch a compressed burst over a full interval. Give it at
		// most one more interval, even if the arrival timestamps barely advance.
		burst := min(q.initialInterval, interval)
		if elapsed/2 < burst && queuedMicros < saturatingAdd(q.arrivalStartMicros, uint64(burst.Microseconds())) {
			return false
		}
	}
	if elapsed < interval {
		return false
	}
	feedback := lane.deliveryFeedbackCycleMicros(rtt)
	// A fresh head restarts observation and clears acceleration, but the previous signal
	// still needs time to propagate on this generation.
	if !q.lastDrop.IsZero() {
		// Delay increases extend an outstanding interval. A faster sample cannot shorten it retroactively.
		// Count from the actual discard so delayed service cannot bunch signals in the next batch.
		spacing := float64(max(q.dropIntervalMicros, intervalMicros)) * float64(time.Microsecond)
		// Only an arrival after a feedback cycle can reflect the sender's response to the last signal.
		wait := max(q.dropFeedbackMicros, feedback)
		// A falling delay makes a new arrival reach the head sooner. If it has already fallen by
		// one target, keep the full interval instead of treating that relief as evidence to accelerate.
		if q.count > 1 && saturatingAdd(age, target) > q.dropAgeMicros &&
			queuedMicros >= saturatingAdd(uint64(q.lastDrop.UnixMicro()), wait) {
			spacing /= math.Sqrt(float64(q.count))
		}
		if float64(now.Sub(q.lastDrop)) < spacing {
			return false
		}
	}
	// A sender's response must also work through the standing ingress queue. Sample that delay once
	// per signal so a growing queue cannot keep postponing the next signal.
	q.dropIntervalMicros = max(intervalMicros, saturatingAdd(age, feedback))
	q.dropFeedbackMicros = feedback
	q.dropAgeMicros = age
	q.lastDrop = now
	q.count++
	return true
}
