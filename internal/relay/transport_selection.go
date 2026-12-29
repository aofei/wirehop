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
	minimumDeliveryWindow = protocol.CapacityProbeFrameSize

	// minimumTransportQueueBytes bounds startup queueing independently from committed feedback credit.
	minimumTransportQueueBytes = 16 * 1024

	// transportQueueHorizon limits ordinary queued admission independently from committed feedback credit.
	transportQueueHorizon = 50 * time.Millisecond

	// transportDemandInterval bounds the sample of new traffic used to restart capacity discovery.
	transportDemandInterval = time.Second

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
			if !faster {
				continue
			}
			queued, retained, ok := candidate.transportBacklog(frameBytes)
			if !ok {
				continue
			}
			score := candidate.scoreBacklog(frameBytes, queued, retained)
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

// canAcceptTransport reports whether the lane can accept one transport frame.
func (l *scheduledLane) canAcceptTransport(frameBytes uint64) bool {
	_, _, ok := l.transportBacklog(frameBytes)
	return ok
}

// transportBacklog bounds unsent work without charging committed flight against the queued budget.
func (l *scheduledLane) transportBacklog(frameBytes uint64) (queued, retained uint64, ok bool) {
	return l.registration.Store.transportBacklog(frameBytes, l.transportQueueLimit())
}

// transportQueueLimit returns the ordinary unsent byte budget at the current delivery rate.
func (l *scheduledLane) transportQueueLimit() uint64 {
	return max(uint64(minimumTransportQueueBytes), l.deliveryRate/uint64(time.Second/transportQueueHorizon))
}

// recordTransportDemand counts newly assigned nonempty transport frames in one-second samples.
func (s *Scheduler) recordTransportDemand(frameBytes uint64, now time.Time) {
	if now.Sub(s.transportDemandStart) >= transportDemandInterval {
		s.transportDemandStart = now
		s.transportDemandBytes = 0
	}
	s.transportDemandBytes = min(baseTransportProbeBytes, s.transportDemandBytes+frameBytes)
	s.lastTransportAt = now
}

// canRefreshTransportProbe avoids spending a new discovery period on isolated traffic. A blocked packet signals
// pressure even if a slow primary cannot fill one queue budget in a second.
func (s *Scheduler) canRefreshTransportProbe(primary *scheduledLane, now time.Time, reserveBytes uint64) bool {
	if s.lastTransportAt.IsZero() || now.Sub(s.lastTransportAt) > transportDemandInterval {
		return false
	}
	if reserveBytes > 0 {
		return true
	}
	required := uint64(minimumTransportQueueBytes)
	if primary != nil {
		required = min(baseTransportProbeBytes, primary.transportQueueLimit())
	}
	return s.transportDemandBytes >= required
}

// probePadding supplies immutable padding shared by capacity probes.
var probePadding [protocol.CapacityProbePaddingSize]byte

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
	refresh := s.canRefreshTransportProbe(primary, now, reserveBytes)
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
		if active && saturatingAdd(candidate.probeBytes, protocol.CapacityProbeFrameSize) > candidate.probeByteLimit {
			continue
		}
		if !active && (now.Before(candidate.nextProbeAt) || !candidate.nextProbeAt.IsZero() && !refresh) {
			continue
		}
		packets, retained := candidate.registration.Store.backlog()
		if reserveBytes > 0 && packets >= candidate.registration.Store.limits.Packets-1 {
			continue
		}
		limit, single := candidate.probeAllowance(reserveBytes)
		if retained > limit || protocol.CapacityProbeFrameSize > limit-retained ||
			!candidate.registration.Store.canAccept(protocol.CapacityProbeFrameSize) {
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
		if bytes > limit || protocol.CapacityProbeFrameSize > limit-bytes ||
			saturatingAdd(probe.probeBytes, protocol.CapacityProbeFrameSize) > byteBudget {
			break
		}
		if err := probe.registration.Store.pushValidatedAt(transmission, protocol.CapacityProbeFrameSize, headroom, now); err != nil {
			break
		}
		probe.probeBytes += protocol.CapacityProbeFrameSize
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
		deferGroupProbes(lanes, probe.registration.PathGroupID, deadline.Add(transportProbeInterval))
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

// transportProbeByteBudget funds four feedback cycles at the incumbent's promotion threshold. The startup allowance
// remains available for small stores, while large samples never exceed one hard store capacity.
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

// probeRepresentatives selects one lane per group to govern fresh discovery. The caller must clear the returned map
// after use.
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

// deferGroupProbes prevents a newly elected representative from starting another period on the same path.
func deferGroupProbes(lanes map[protocol.LaneID]*scheduledLane, group protocol.PathGroupID, until time.Time) {
	for _, lane := range lanes {
		if lane.registration.PathGroupID == group && lane.nextProbeAt.Before(until) {
			lane.nextProbeAt = until
		}
	}
}

// recordTransportPrimary updates discovery cooldowns and the hold interval when the primary changes.
func (s *Scheduler) recordTransportPrimary(lanes map[protocol.LaneID]*scheduledLane, previous protocol.LaneID,
	lane *scheduledLane, now time.Time) {
	if previous == lane.registration.LaneID {
		return
	}
	next := now.Add(transportProbeInterval)
	if old := lanes[previous]; old != nil && old.registration.PathGroupID != lane.registration.PathGroupID {
		deferGroupProbes(lanes, old.registration.PathGroupID, next)
	}
	deferGroupProbes(lanes, lane.registration.PathGroupID, next)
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

// deliveryWindows returns the normal, probe, and measurement credit for the carrier writer. A pending packet
// limits admission of new probes but does not reduce credit for probes already queued.
func (l *scheduledLane) deliveryWindows() (normal, probe, measurement uint64) {
	normal = l.deliveryWindowBytes()
	probe, _ = l.probeAllowanceForWindow(normal, 0)
	return normal, probe, l.drainWindowBytes()
}

// probeAllowance returns the discovery byte limit and whether only one probe may be outstanding.
func (l *scheduledLane) probeAllowance(reserveBytes uint64) (uint64, bool) {
	return l.probeAllowanceForWindow(l.deliveryWindowBytes(), reserveBytes)
}

// probeAllowanceForWindow adjusts the normal window for padding, pending traffic, and startup limits.
func (l *scheduledLane) probeAllowanceForWindow(window, reserveBytes uint64) (uint64, bool) {
	single := !l.rateObserved || window < minimumDeliveryWindow+2*protocol.CapacityProbeFrameSize
	// Reserve pending traffic against the normal window, independently of the startup padding cap.
	if reserveBytes > 0 {
		window -= min(window, reserveBytes)
	} else if !single {
		window = min(uint64(l.registration.Store.limits.Bytes), saturatingAdd(window, window-minimumDeliveryWindow))
	}
	// The first sample can consume a full token bucket at line rate. Finish one startup window before
	// expanding padding credit. A partial final frame must still leave room for one whole probe.
	if !single && l.lastDataBytes > 0 && l.lastDataBytes < initialDeliveryWindow {
		window = min(window, max(minimumDeliveryWindow, initialDeliveryWindow-l.lastDataBytes))
	}
	return window, single
}

// deliveryWindowBytes bounds committed-unreported flight by four recent feedback cycles and a small sampling allowance.
func (l *scheduledLane) deliveryWindowBytes() uint64 {
	return l.windowBytes(l.deliveryWindowHorizonMicros())
}

// drainWindowBytes allows the finite accepted cut to drain using the observed feedback cycle without validating it. New
// admission stays paused, the ordinary propagation floor is unchanged, and all retention limits still apply.
func (l *scheduledLane) drainWindowBytes() uint64 {
	rtt := max(l.minimumRTTMicros, l.rttMicros, l.latestRTTMicros)
	return l.windowBytes(l.windowHorizonMicros(rtt))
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

// unloadedRTTMicros uses the operating estimate until the first valid timing sample.
func (l *scheduledLane) unloadedRTTMicros() uint64 {
	if l.minimumRTTMicros != 0 {
		return l.minimumRTTMicros
	}
	return l.rttMicros
}

// deliveryWindowHorizonMicros returns the flight horizon for ordinary traffic.
func (l *scheduledLane) deliveryWindowHorizonMicros() uint64 {
	return l.windowHorizonMicros(l.unloadedRTTMicros())
}

// windowHorizonMicros returns four feedback cycles for the given RTT, saturating on overflow.
func (l *scheduledLane) windowHorizonMicros(rtt uint64) uint64 {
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
