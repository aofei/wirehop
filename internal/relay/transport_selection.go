package relay

import (
	"math"
	"time"

	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/protocol"
)

const (
	// initialDeliveryWindow bounds startup before any delivery-rate sample is available.
	initialDeliveryWindow = 16 * 1024

	// minimumDeliveryWindow allows one full probe even at the lowest measured rates.
	minimumDeliveryWindow = protocol.ProbeFrameSize

	// minimumTransportQueueBytes bounds startup queueing independently from committed feedback credit.
	minimumTransportQueueBytes = 16 * 1024
	// transportQueueHorizon limits ordinary queued admission independently from committed feedback credit.
	transportQueueHorizon = 50 * time.Millisecond
	// transportProbeInterval bounds redundant discovery traffic on established paths.
	transportProbeInterval = 30 * time.Second
	// minimumTransportProbeDuration lets a high-delay path grow beyond its initial flight.
	minimumTransportProbeDuration = 4 * time.Second
	// maximumTransportProbeDuration bounds discovery on very high-delay paths.
	maximumTransportProbeDuration = 8 * time.Second
	// baseTransportProbeBytes bounds discovery unless one path receives an incumbent-sized capacity sample.
	baseTransportProbeBytes = 2 * 1024 * 1024
	// minimumTransportHoldDuration prevents repeated primary changes while the inner flow adjusts to a new RTT.
	minimumTransportHoldDuration = 2 * time.Second
	// maximumTransportHoldDuration bounds primary hysteresis on very high-delay paths.
	maximumTransportHoldDuration = 8 * time.Second
)

// selectTransportCandidates preserves healthy transport despite predicted deadline risk and permits capacity promotion.
// Active timing pauses retain the current healthy primary without changing its assignment.
func (s *Scheduler) selectTransportCandidates(lanes map[protocol.LaneID]*scheduledLane, preferred protocol.LaneID,
	frameBytes, maximumScore uint64, now time.Time) laneCandidates {
	primary := lanes[preferred]
	healthyPreferred := primary != nil && !primary.degraded && !primary.abandoning
	if !s.measurementStarted.IsZero() && (healthyPreferred || s.measurementQuiet) {
		if !healthyPreferred || !primary.canAcceptTransport(frameBytes) {
			return laneCandidates{}
		}
		return laneCandidates{lanes: [2]*scheduledLane{primary}, count: 1, available: true}
	}
	holding := healthyPreferred && now.Before(s.transportHoldUntil)
	if !healthyPreferred {
		primary = nil
		for _, candidate := range s.transportLaneOrder(lanes) {
			if candidate.degraded || candidate.abandoning || frameBytes > uint64(candidate.registration.Store.limits.Bytes) {
				continue
			}
			if primary == nil || candidate.rttMicros < primary.rttMicros ||
				candidate.rttMicros == primary.rttMicros && candidate.registration.LaneID < primary.registration.LaneID {
				primary = candidate
			}
		}
		if primary == nil {
			return laneCandidates{}
		}
	}
	if !holding {
		var best *scheduledLane
		var promotionScoreLimit uint64
		promotionLimitSet := false
		for _, candidate := range s.transportLaneOrder(lanes) {
			if candidate == primary || candidate.degraded || candidate.abandoning || !candidate.rateObserved ||
				frameBytes > uint64(candidate.registration.Store.limits.Bytes) {
				continue
			}
			faster := candidate.deliveryRate > saturatingAdd(primary.deliveryRate, primary.deliveryRate/4)
			if !faster || !candidate.canAcceptTransport(frameBytes) {
				continue
			}
			score := candidate.score(frameBytes)
			if score >= maximumScore {
				continue
			}
			if !promotionLimitSet {
				promotionScoreLimit = math.MaxUint64
				gap := now.Sub(s.lastTransportAt)
				if s.lastTransportAt.IsZero() ||
					gap > time.Duration(frameBytes*uint64(time.Second)/primary.deliveryRate) {
					promotionScoreLimit = primary.score(frameBytes)
				}
				promotionLimitSet = true
			}
			// Isolated or regularly spaced packets need a completion improvement. Offering another
			// packet within its primary serialization time permits immediate capacity promotion.
			// Finite bursts and mixed packet sizes can also satisfy this direction-local signal.
			if score >= promotionScoreLimit {
				continue
			}
			if best == nil || candidate.deliveryRate > best.deliveryRate ||
				candidate.deliveryRate == best.deliveryRate && candidate.registration.LaneID < best.registration.LaneID {
				best = candidate
			}
		}
		if best != nil {
			primary = best
		}
	}
	if !healthyPreferred && primary.score(frameBytes) >= maximumScore {
		return selectTimelyTransportLane(lanes, frameBytes, maximumScore)
	}
	if !primary.canAcceptTransport(frameBytes) {
		return laneCandidates{}
	}
	return laneCandidates{lanes: [2]*scheduledLane{primary}, count: 1, available: true}
}

// transportLaneOrder reuses lane membership while reading mutable prediction and admission state from live lanes.
// Registration and removal invalidate the order before another packet can use it.
func (s *Scheduler) transportLaneOrder(lanes map[protocol.LaneID]*scheduledLane) []*scheduledLane {
	if len(s.transportOrder) == 0 {
		for _, lane := range lanes {
			s.transportOrder = append(s.transportOrder, lane)
		}
	}
	return s.transportOrder
}

// canAcceptTransport bounds unsent work without charging committed flight against the queued budget.
func (l *scheduledLane) canAcceptTransport(frameBytes uint64) bool {
	limit := max(uint64(minimumTransportQueueBytes), l.deliveryRate/uint64(time.Second/transportQueueHorizon))
	return l.registration.Store.canAcceptQueued(frameBytes, limit)
}

// probePadding supplies immutable payload storage shared by capacity probes.
var probePadding [protocol.ProbePayloadSize]byte

// fillTransportProbe samples one eligible path without consuming packet IDs or producing UDP traffic.
func (s *Scheduler) fillTransportProbe(lanes map[protocol.LaneID]*scheduledLane, preferred protocol.LaneID,
	now time.Time, reserveBytes uint64) bool {
	if !s.measurementStarted.IsZero() || len(lanes) < 2 {
		return false
	}
	waitingDrain := s.measurementDrain != nil || s.pendingMeasurementDrain.Load()
	var group protocol.PathGroupID
	distinct := false
	// Fund one complete larger sample instead of splitting it into inconclusive samples across many paths.
	boostedPeriod := false
	for _, lane := range lanes {
		if now.Before(lane.probeUntil) && lane.probeByteLimit > baseTransportProbeBytes {
			boostedPeriod = true
		}
		if lane.degraded || lane.abandoning {
			continue
		}
		if group.IsZero() {
			group = lane.registration.PathGroupID
		} else if lane.registration.PathGroupID != group {
			distinct = true
		}
	}
	if !distinct {
		return false
	}
	primary := lanes[preferred]
	var groups map[protocol.PathGroupID]*scheduledLane
	var probe, boosted *scheduledLane
	for _, candidate := range lanes {
		active := now.Before(candidate.probeUntil)
		if waitingDrain && !active {
			continue
		}
		if candidate.degraded || candidate.abandoning || candidate.registration.LaneID == preferred && !active {
			continue
		}
		if active && saturatingAdd(candidate.probeBytes, protocol.ProbeFrameSize) > candidate.probeByteLimit {
			continue
		}
		if !active && (now.Before(candidate.nextProbeAt) || !candidate.nextProbeAt.IsZero() &&
			(s.lastTransportAt.IsZero() || now.Sub(s.lastTransportAt) > time.Second)) {
			continue
		}
		packets, retained := candidate.registration.Store.backlog()
		if reserveBytes > 0 && packets >= candidate.registration.Store.limits.Packets-1 {
			continue
		}
		limit, single := candidate.probeAllowance(reserveBytes)
		if retained > limit || protocol.ProbeFrameSize > limit-retained ||
			!candidate.registration.Store.canAccept(protocol.ProbeFrameSize) {
			continue
		}
		if single && candidate.registration.Store.hasProbe() {
			continue
		}
		if !active {
			if groups == nil {
				groups = s.probeRepresentatives(lanes, preferred, now)
			}
			if groups[candidate.registration.PathGroupID] != candidate {
				continue
			}
			// Equal bursts can end on the same lane every period. Rotate the larger allowance
			// independently of the last batch, among paths that can use the extra credit.
			if !boostedPeriod && primary != nil && probeLaneBefore(candidate, boosted, s.lastBoostedProbeLane) &&
				candidate.transportProbeByteBudget(primary) > baseTransportProbeBytes {
				boosted = candidate
			}
		}
		if probeLaneBefore(candidate, probe, s.lastProbeLane) {
			probe = candidate
		}
	}
	clear(groups)
	if probe == nil {
		return false
	}
	limit, single := probe.probeAllowance(reserveBytes)
	deadline := probe.probeUntil
	byteBudget := probe.probeByteLimit
	newPeriod := !now.Before(deadline)
	if newPeriod {
		probe.probeBytes = 0
		byteBudget = baseTransportProbeBytes
		if probe == boosted {
			byteBudget = probe.transportProbeByteBudget(primary)
		}
		duration := maximumTransportProbeDuration
		if probe.rttMicros < uint64(maximumTransportProbeDuration/time.Microsecond)/8 {
			duration = max(minimumTransportProbeDuration, time.Duration(probe.rttMicros*8)*time.Microsecond)
		}
		deadline = now.Add(duration)
	}
	progressed := false
	s.lastProbeLane = probe.registration.LaneID
	headroom := 0
	if reserveBytes > 0 {
		// Ingress already charges the pending packet and its payload to the shared budget.
		// Leave enough space for framing when the writer frees the primary's queue.
		headroom = maximumFrameOverhead
	}
	transmission := retainedTransmission{
		deadlineMicros: uint64(deadline.UnixMicro()),
		packet:         datagram.Packet{Payload: probePadding[:]},
	}
	for range maximumDataBatchFrames {
		packets, bytes := probe.registration.Store.backlog()
		if reserveBytes > 0 && packets >= probe.registration.Store.limits.Packets-1 {
			break
		}
		if bytes > limit || protocol.ProbeFrameSize > limit-bytes ||
			saturatingAdd(probe.probeBytes, protocol.ProbeFrameSize) > byteBudget {
			break
		}
		if err := probe.registration.Store.pushValidatedAt(transmission, protocol.ProbeFrameSize, headroom, now); err != nil {
			break
		}
		probe.probeBytes += protocol.ProbeFrameSize
		progressed = true
		if single {
			break
		}
	}
	if progressed && newPeriod {
		if probe == boosted {
			s.lastBoostedProbeLane = probe.registration.LaneID
		}
		probe.probeByteLimit = byteBudget
		probe.probeUntil = deadline
		probe.nextProbeAt = deadline.Add(transportProbeInterval)
	}
	return progressed
}

// probeLaneBefore reports whether candidate comes first in lane ID order starting just after cursor.
func probeLaneBefore(candidate, current *scheduledLane, cursor protocol.LaneID) bool {
	if current == nil {
		return true
	}
	left, right := candidate.registration.LaneID, current.registration.LaneID
	if (left > cursor) != (right > cursor) {
		return left > cursor
	}
	return left < right
}

// transportProbeByteBudget funds four feedback cycles at the incumbent's promotion threshold.
// The startup allowance remains available for small stores, while large samples never exceed one hard store capacity.
func (l *scheduledLane) transportProbeByteBudget(primary *scheduledLane) uint64 {
	if primary == nil {
		return baseTransportProbeBytes
	}
	maximum := max(uint64(baseTransportProbeBytes), uint64(l.registration.Store.limits.Bytes))
	rate := saturatingAdd(primary.deliveryRate, primary.deliveryRate/4)
	horizon := l.deliveryWindowHorizonMicros()
	if horizon == math.MaxUint64 || rate > math.MaxUint64/horizon {
		return maximum
	}
	return min(maximum, max(uint64(baseTransportProbeBytes), rate*horizon/1_000_000))
}

// probeRepresentatives selects one lane per group to govern fresh discovery.
// The caller must clear the returned map after use.
func (s *Scheduler) probeRepresentatives(lanes map[protocol.LaneID]*scheduledLane, preferred protocol.LaneID,
	now time.Time) map[protocol.PathGroupID]*scheduledLane {
	if s.probeGroups == nil {
		s.probeGroups = make(map[protocol.PathGroupID]*scheduledLane)
	}
	groups := s.probeGroups
	for _, lane := range lanes {
		// A stalled representative can resume its original period on feedback. Do not let
		// a sibling start a second period on the same path while the first can recover.
		if lane.abandoning || lane.degraded && !now.Before(lane.probeUntil) {
			continue
		}
		group := lane.registration.PathGroupID
		if probeRepresentativeBetter(lane, groups[group], preferred, now) {
			groups[group] = lane
		}
	}
	return groups
}

// probeRepresentativeBetter prefers the primary, an active discovery period, and then the lowest RTT and lane ID.
func probeRepresentativeBetter(candidate, current *scheduledLane, preferred protocol.LaneID, now time.Time) bool {
	if current == nil {
		return true
	}
	if current.registration.LaneID == preferred {
		return false
	}
	if candidate.registration.LaneID == preferred {
		return true
	}
	active := now.Before(candidate.probeUntil)
	if active != now.Before(current.probeUntil) {
		return active
	}
	return candidate.rttMicros < current.rttMicros || candidate.rttMicros == current.rttMicros &&
		candidate.registration.LaneID < current.registration.LaneID
}

// recordTransportAssignment commits discovery state only after a successful store transfer.
func (s *Scheduler) recordTransportAssignment(lanes map[protocol.LaneID]*scheduledLane, previous protocol.LaneID,
	lane *scheduledLane, now time.Time) {
	s.lastTransportAt = now
	if previous == lane.registration.LaneID {
		return
	}
	if old := lanes[previous]; old != nil && !now.Before(old.probeUntil) {
		old.nextProbeAt = now.Add(transportProbeInterval)
	}
	if !now.Before(lane.probeUntil) {
		lane.nextProbeAt = now.Add(transportProbeInterval)
	}
	hold := minimumTransportHoldDuration
	if lane.rttMicros < uint64(maximumTransportHoldDuration/time.Microsecond)/4 {
		hold = max(hold, time.Duration(lane.rttMicros*4)*time.Microsecond)
	} else {
		hold = maximumTransportHoldDuration
	}
	if !previous.IsZero() {
		s.transportHoldUntil = now.Add(hold)
	} else {
		s.transportHoldUntil = time.Time{}
	}
}

// probeWindowBytes returns the byte credit available for capacity discovery.
func (l *scheduledLane) probeWindowBytes(reserveBytes uint64) uint64 {
	window, _ := l.probeAllowance(reserveBytes)
	return window
}

// probeAllowance returns the discovery byte limit and whether only one probe may be outstanding.
func (l *scheduledLane) probeAllowance(reserveBytes uint64) (uint64, bool) {
	window := l.deliveryWindowBytes()
	single := !l.rateObserved || window < minimumDeliveryWindow+2*protocol.ProbeFrameSize
	if !single && reserveBytes == 0 {
		window = min(uint64(l.registration.Store.limits.Bytes), saturatingAdd(window, window-minimumDeliveryWindow))
	}
	return window - min(window, reserveBytes), single
}

// deliveryWindowBytes bounds committed-unreported flight by four recent feedback cycles and a small sampling allowance.
func (l *scheduledLane) deliveryWindowBytes() uint64 {
	return l.windowBytes(l.deliveryWindowHorizonMicros())
}

// drainWindowBytes allows the finite accepted cut to drain using the observed feedback cycle without validating it.
// New admission stays paused, the ordinary propagation floor is unchanged, and all retention limits still apply.
func (l *scheduledLane) drainWindowBytes() uint64 {
	cycle := l.deliveryFeedbackCycleMicros(max(l.minimumRTTMicros, l.rttMicros, l.latestRTTMicros))
	horizon := uint64(math.MaxUint64)
	if cycle <= math.MaxUint64/4 {
		horizon = cycle * 4
	}
	return l.windowBytes(horizon)
}

// windowBytes converts a bounded flight horizon to bytes without exceeding the lane's retention limit.
func (l *scheduledLane) windowBytes(interval uint64) uint64 {
	maximum := uint64(l.registration.Store.limits.Bytes)
	if !l.rateObserved {
		return min(maximum, initialDeliveryWindow)
	}
	if interval == math.MaxUint64 || l.deliveryRate > math.MaxUint64/interval {
		return maximum
	}
	bytes := l.deliveryRate * interval / 1_000_000
	return min(maximum, saturatingAdd(bytes, minimumDeliveryWindow))
}

// deliveryWindowHorizonMicros returns four feedback cycles before byte conversion and the sampling allowance.
func (l *scheduledLane) deliveryWindowHorizonMicros() uint64 {
	rtt := l.minimumRTTMicros
	if rtt == 0 {
		rtt = l.rttMicros
	}
	cycle := l.deliveryFeedbackCycleMicros(rtt)
	if cycle > math.MaxUint64/4 {
		return math.MaxUint64
	}
	return cycle * 4
}

// deliveryFeedbackCycleMicros includes the RTT, routed feedback delay, and report interval allowance.
func (l *scheduledLane) deliveryFeedbackCycleMicros(rtt uint64) uint64 {
	cycle := max(rtt, saturatingAdd(rtt/2, l.feedbackDelayMicros))
	return saturatingAdd(cycle, uint64(defaultReportInterval/time.Microsecond))
}
