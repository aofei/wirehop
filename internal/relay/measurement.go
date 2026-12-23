package relay

import (
	"context"
	"sync"
	"time"

	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/protocol"
)

const (
	// measurementPauseLimit bounds the whole transaction, including preparation before the timed exchange. Two
	// wire-hold intervals leave room for delayed prefix feedback as well as the timed exchange.
	measurementPauseLimit = 2 * time.Duration(protocol.MaxRTTCalibrationHoldMicros) * time.Microsecond

	// measurementRetryInterval bounds unsuccessful attempts and unsolicited peer hints.
	measurementRetryInterval = 5 * time.Second

	// measurementQuietRatio limits recurring pause cost to one part in fifty of elapsed runtime.
	measurementQuietRatio = 49
)

// RTTCalibrationWrite samples a phase at the carrier writer. Build returns false for an expired operation. Sent runs only
// after a complete successful write. SendRTTCalibration must enqueue the request and leave Build to the writer.
type RTTCalibrationWrite struct {
	Build func(uint64) (protocol.RTTCalibration, bool)
	Sent  func()
}

// measurementAttempt samples one actual carrier within the session operation's non-extendable pause.
type measurementAttempt struct {
	id          uint64
	peer        LaneRegistration
	sample      clockmap.Sample
	probeBudget uint64
	replyBudget uint64
	ctx         context.Context
	cancel      context.CancelFunc // Only the initial target owns operation cancellation.
	ready       <-chan struct{}
	proof       func() (time.Time, bool)
	stage       protocol.RTTCalibrationKind
	prepared    bool
	peerReady   bool
	readyQueued bool
	finished    bool

	// The initial target records why preparation ended until the scheduler reopens Data.
	localWithdrawal bool
	peerCanceled    bool
}

// measurementCoordinator owns the sole operation across all session carrier readers and writers. The scheduler owns
// Data gates. This mutex never covers carrier I/O or a blocking wait.
type measurementCoordinator struct {
	mu         sync.Mutex
	scheduler  *Scheduler
	peers      map[protocol.LaneID]LaneRegistration
	active     *measurementAttempt
	attempts   map[protocol.LaneID]*measurementAttempt
	sealed     bool // The client seals before queuing Probes. The server seals on the first received Probe.
	nextID     uint64
	lastPeerID uint64                   // Highest client Begin or Cancel, including a Cancel that arrived first.
	declined   map[protocol.LaneID]bool // Targets already declined for lastPeerID.
	nextAt     time.Time
	nextHintAt time.Time
	closed     bool
}

// register publishes one exact target generation after scheduler admission.
func (m *measurementCoordinator) register(peer LaneRegistration) {
	m.mu.Lock()
	m.peers[peer.LaneID] = peer
	m.mu.Unlock()
}

// remove withdraws a target without retracting any exposed quiet promise.
func (m *measurementCoordinator) remove(laneID protocol.LaneID, generation uint64) {
	m.mu.Lock()
	if m.peers[laneID].Generation == generation {
		delete(m.peers, laneID)
	}
	m.mu.Unlock()
}

// close releases the operation on session shutdown.
func (m *measurementCoordinator) close() {
	m.mu.Lock()
	m.closed = true
	if m.active != nil {
		m.active.cancel()
		m.active = nil
	}
	clear(m.peers)
	clear(m.attempts)
	m.mu.Unlock()
}

// request coalesces controller requests independently of Ping/Pong scheduling.
func (m *measurementCoordinator) request(target protocol.LaneGeneration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	peer, ok := m.peers[target.LaneID]
	if !ok || peer.Generation != target.Generation || peer.SendRTTCalibration == nil || m.closed ||
		now.Before(m.nextAt) {
		return
	}
	if m.active != nil && m.attempts[target.LaneID] != nil {
		return
	}
	if !peer.RTTCalibrationInitiator {
		if now.Before(m.nextHintAt) || m.active != nil && m.sealed {
			return
		}
		m.nextHintAt = now.Add(measurementRetryInterval)
		if m.active != nil {
			// Only the directional primary blocks readiness before its Begin arrives.
			m.queueIncludeLocked(peer)
			return
		}
		lastID := m.lastPeerID
		peer.SendRTTCalibration(RTTCalibrationWrite{Build: func(uint64) (protocol.RTTCalibration, bool) {
			m.mu.Lock()
			defer m.mu.Unlock()
			current := !m.closed && m.lastPeerID == lastID && m.peers[peer.LaneID].Generation == peer.Generation
			return protocol.RTTCalibration{Kind: protocol.RTTCalibrationHint}, current
		}})
		return
	}
	if m.active != nil {
		m.joinLocked(peer, false)
		return
	}
	m.startClientLocked(peer, true)
}

// startClientLocked allocates an operation for the requesting carrier generation.
func (m *measurementCoordinator) startClientLocked(peer LaneRegistration, localRequest bool) {
	if m.nextID == ^uint64(0) {
		return
	}
	m.nextID++
	m.startLocked(peer, m.nextID, localRequest)
}

// startLocked reserves session ownership before asynchronously preparing both endpoints.
func (m *measurementCoordinator) startLocked(peer LaneRegistration, id uint64, localRequest bool) {
	ctx, cancel := context.WithTimeout(context.Background(), measurementPauseLimit)
	a := &measurementAttempt{id: id, peer: peer, ctx: ctx, cancel: cancel}
	if !peer.RTTCalibrationInitiator {
		a.stage = protocol.RTTCalibrationBegin
	}
	m.active = a
	m.attempts = map[protocol.LaneID]*measurementAttempt{peer.LaneID: a}
	m.sealed = false
	target := protocol.LaneGeneration{LaneID: peer.LaneID, Generation: peer.Generation}
	a.ready, a.proof = m.scheduler.beginMeasurementDrain(ctx, target, localRequest, func(cost time.Duration) uint64 {
		return m.released(a, cost)
	})
	if a.ready == nil {
		m.active = nil
		clear(m.attempts)
		m.nextAt = time.Now().Add(measurementRetryInterval)
		a.cancel()
		return
	}
	m.prepareLocked(a)
}

// joinLocked returns a newly enrolled generation within the same fixed session pause, or nil once enrollment ends.
func (m *measurementCoordinator) joinLocked(peer LaneRegistration, receivedBegin bool) *measurementAttempt {
	root := m.active
	if root.ctx.Err() != nil || root.finished || m.sealed {
		return nil
	}
	a := &measurementAttempt{
		id:    root.id,
		peer:  peer,
		ctx:   root.ctx,
		ready: root.ready,
		proof: root.proof,
	}
	if !peer.RTTCalibrationInitiator && receivedBegin {
		a.stage = protocol.RTTCalibrationBegin
	}
	m.attempts[peer.LaneID] = a
	m.prepareLocked(a)
	return a
}

// includePrimary enrolls an active directional primary without requiring a separate timing refresh decision.
func (m *measurementCoordinator) includePrimary(target protocol.LaneGeneration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	peer, ok := m.peers[target.LaneID]
	if !ok || peer.Generation != target.Generation || m.active == nil || m.active.ctx.Err() != nil ||
		m.attempts[target.LaneID] != nil {
		return
	}
	a := m.joinLocked(peer, false)
	if a == nil || peer.RTTCalibrationInitiator {
		return
	}
	if !m.queueIncludeLocked(peer) {
		// An independent client Begin may still enroll this unannounced carrier before timing starts.
		delete(m.attempts, peer.LaneID)
	}
}

// queueIncludeLocked binds a server invitation to the operation that requested this generation.
func (m *measurementCoordinator) queueIncludeLocked(peer LaneRegistration) bool {
	root := m.active
	return peer.SendRTTCalibration(RTTCalibrationWrite{Build: func(uint64) (protocol.RTTCalibration, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.active != root || root.ctx.Err() != nil || m.sealed || m.peers[peer.LaneID].Generation != peer.Generation {
			return protocol.RTTCalibration{}, false
		}
		return protocol.RTTCalibration{Kind: protocol.RTTCalibrationIncludeLane, ID: root.id}, true
	}})
}

// ownsLocked identifies a current member without accepting completions from an earlier session pause.
func (m *measurementCoordinator) ownsLocked(a *measurementAttempt) bool {
	return m.active != nil && m.attempts[a.peer.LaneID] == a && !a.finished
}

// prepareLocked queues one target's preparation while all members share the session drain and its deadline.
func (m *measurementCoordinator) prepareLocked(a *measurementAttempt) {
	peer := a.peer
	if peer.RTTCalibrationInitiator && !peer.SendRTTCalibration(RTTCalibrationWrite{Build: func(uint64) (protocol.RTTCalibration, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if !m.ownsLocked(a) || a.ctx.Err() != nil || m.peers[peer.LaneID].Generation != peer.Generation {
			return protocol.RTTCalibration{}, false
		}
		a.stage = protocol.RTTCalibrationBegin
		return protocol.RTTCalibration{Kind: protocol.RTTCalibrationBegin, ID: a.id}, true
	}}) {
		m.finishLocked(a)
	}
	go func() {
		select {
		case <-a.ctx.Done():
		case <-a.ready:
			m.prepared(a)
		}
		<-a.ctx.Done()
		m.finish(a)
	}()
}

// prepared announces server readiness or starts the probe after both preparations have completed.
func (m *measurementCoordinator) prepared(a *measurementAttempt) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.usableLocked(a) {
		m.finishLocked(a)
		return
	}
	a.prepared = true
	if a.peer.RTTCalibrationInitiator {
		m.probePreparedLocked()
	} else {
		m.readyPreparedLocked()
	}
}

// readyPreparedLocked confirms each member only after the client has enrolled every server-requested primary.
func (m *measurementCoordinator) readyPreparedLocked() {
	for _, member := range m.attempts {
		if !member.finished && (member.stage == 0 || !member.prepared) {
			return
		}
	}
	for _, member := range m.attempts {
		if member.finished || member.readyQueued {
			continue
		}
		member.readyQueued = true
		if !m.queueReadyLocked(member) {
			// The client waits for every Ready. Withdraw while other writers can still be stopped.
			if m.revokePreparationLocked() {
				return
			}
			m.finishLocked(member)
		}
	}
}

// queueReadyLocked acknowledges one actual carrier's membership and the shared session prefix proof.
func (m *measurementCoordinator) queueReadyLocked(a *measurementAttempt) bool {
	return a.peer.SendRTTCalibration(RTTCalibrationWrite{Build: func(uint64) (protocol.RTTCalibration, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if !m.usableLocked(a) {
			return protocol.RTTCalibration{}, false
		}
		a.stage = protocol.RTTCalibrationReady
		return protocol.RTTCalibration{Kind: protocol.RTTCalibrationReady, ID: a.id, Accepted: true}, true
	}})
}

// probePreparedLocked seals the cohort once both endpoints have prepared every enrolled carrier.
func (m *measurementCoordinator) probePreparedLocked() {
	if m.sealed {
		return
	}
	for _, member := range m.attempts {
		if !member.finished && (!member.prepared || !member.peerReady) {
			return
		}
	}
	m.sealed = true
	for _, member := range m.attempts {
		if !member.finished {
			m.queueProbeLocked(member)
		}
	}
}

// queueProbeLocked samples the requesting carrier while the session remains quiet.
func (m *measurementCoordinator) queueProbeLocked(a *measurementAttempt) {
	if !a.peer.SendRTTCalibration(RTTCalibrationWrite{Build: func(now uint64) (protocol.RTTCalibration, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if !m.usableLocked(a) {
			return protocol.RTTCalibration{}, false
		}
		budget := m.budgetLocked(a)
		if budget == 0 {
			return protocol.RTTCalibration{}, false
		}
		a.sample.LocalSendMicros = now
		a.probeBudget = budget
		a.stage = protocol.RTTCalibrationProbe
		return protocol.RTTCalibration{
			Kind:            protocol.RTTCalibrationProbe,
			ID:              a.id,
			ProbeSendMicros: now,
			HoldMicros:      budget,
		}, true
	}}) {
		m.finishLocked(a)
	}
}

// usableLocked checks operation ownership, the actual generation, and the scheduler's unchanged session prefix proof.
func (m *measurementCoordinator) usableLocked(a *measurementAttempt) bool {
	if !m.ownsLocked(a) || a.ctx.Err() != nil || a.proof == nil {
		return false
	}
	if m.peers[a.peer.LaneID].Generation != a.peer.Generation {
		return false
	}
	_, valid := a.proof()
	return valid
}

// budgetLocked samples the remaining promise without extending the operation or scheduler deadline.
func (m *measurementCoordinator) budgetLocked(a *measurementAttempt) uint64 {
	deadline, valid := a.proof()
	if !valid {
		return 0
	}
	if own, ok := a.ctx.Deadline(); ok && own.Before(deadline) {
		deadline = own
	}
	return min(protocol.MaxRTTCalibrationHoldMicros, uint64(max(0, time.Until(deadline)/time.Microsecond)))
}

// ObserveRTTCalibration dispatches a parsed message on its actual carrier generation. Retired generations are ignored.
// Current generations check direction before operation identity. Either peer can withdraw preparation across lanes.
// Timing phases must match an unfinished target's expected phase.
func (s *Scheduler) ObserveRTTCalibration(source protocol.LaneGeneration, value protocol.RTTCalibration, now uint64) error {
	if s.measurements == nil {
		return nil
	}
	m := s.measurements
	m.mu.Lock()
	defer m.mu.Unlock()
	peer, ok := m.peers[source.LaneID]
	if !ok || peer.Generation != source.Generation || m.closed {
		return nil
	}
	if value.Kind == protocol.RTTCalibrationCancel {
		m.observeCancelLocked(value.ID, peer.RTTCalibrationInitiator)
		return nil
	}
	fromServer := value.Kind == protocol.RTTCalibrationHint || value.Kind == protocol.RTTCalibrationIncludeLane ||
		value.Kind == protocol.RTTCalibrationReady || value.Kind == protocol.RTTCalibrationReply
	if peer.RTTCalibrationInitiator != fromServer {
		return ErrUnexpectedFrame
	}
	switch value.Kind {
	case protocol.RTTCalibrationHint:
		if m.active == nil && !time.Now().Before(m.nextAt) {
			m.startClientLocked(peer, false)
		}
		return nil
	case protocol.RTTCalibrationIncludeLane:
		if m.active != nil && m.active.id == value.ID && m.attempts[peer.LaneID] == nil {
			m.joinLocked(peer, false)
		}
		return nil
	}
	if m.active != nil && m.active.id == value.ID && m.active.ctx.Err() != nil {
		return nil
	}
	if value.Kind == protocol.RTTCalibrationBegin {
		if m.active != nil && m.active.id == value.ID {
			if member := m.attempts[peer.LaneID]; member == nil {
				m.joinLocked(peer, true)
			} else if member.peer.Generation == source.Generation && member.stage == 0 && !member.finished {
				// An enrolled server primary still requires Begin before accepting its actual Probe.
				member.stage = protocol.RTTCalibrationBegin
				m.readyPreparedLocked()
			}
			return nil
		}
		if value.ID <= m.lastPeerID {
			// Each enrolled carrier needs its own Ready, even if cooldown ended between Begins.
			if value.ID == m.lastPeerID && len(m.declined) != 0 && !m.declined[peer.LaneID] {
				m.rejectBeginLocked(peer, value.ID)
			}
			return nil
		}
		m.lastPeerID = value.ID
		clear(m.declined)
		if m.active == nil && !time.Now().Before(m.nextAt) {
			m.startLocked(peer, value.ID, false)
			if m.active != nil {
				return nil
			}
		}
		m.rejectBeginLocked(peer, value.ID)
		return nil
	}
	a := m.attempts[source.LaneID]
	if a == nil || a.id != value.ID || a.finished {
		return nil
	}
	if source.Generation != a.peer.Generation {
		return nil
	}
	if value.Kind == protocol.RTTCalibrationReady {
		if a.stage != protocol.RTTCalibrationBegin {
			return ErrUnexpectedFrame
		}
		a.stage = protocol.RTTCalibrationReady
		if !value.Accepted {
			m.finishLocked(a)
			m.probePreparedLocked()
			return nil
		}
		a.peerReady = true
		m.probePreparedLocked()
		return nil
	}
	switch value.Kind {
	case protocol.RTTCalibrationProbe:
		if a.stage != protocol.RTTCalibrationReady {
			return ErrUnexpectedFrame
		}
		m.sealed = true
		a.sample.LocalSendMicros = value.ProbeSendMicros
		a.sample.RemoteReceiveMicros = now
		a.probeBudget = value.HoldMicros
		a.stage = protocol.RTTCalibrationProbe
		if !peer.SendRTTCalibration(RTTCalibrationWrite{Build: func(send uint64) (protocol.RTTCalibration, bool) {
			m.mu.Lock()
			defer m.mu.Unlock()
			if !m.ownsLocked(a) || a.ctx.Err() != nil {
				return protocol.RTTCalibration{}, false
			}
			a.sample.RemoteSendMicros = send
			if m.usableLocked(a) {
				a.replyBudget = m.budgetLocked(a)
			}
			a.stage = protocol.RTTCalibrationReply
			return protocol.RTTCalibration{
				Kind:               protocol.RTTCalibrationReply,
				ID:                 a.id,
				ProbeReceiveMicros: a.sample.RemoteReceiveMicros,
				ReplySendMicros:    send,
				HoldMicros:         a.replyBudget,
			}, true
		}}) {
			// No Reply reached the writer, so this target has not exposed a hold promise.
			m.finishLocked(a)
		}
	case protocol.RTTCalibrationReply:
		if a.stage != protocol.RTTCalibrationProbe {
			return ErrUnexpectedFrame
		}
		a.sample.RemoteReceiveMicros = value.ProbeReceiveMicros
		a.sample.RemoteSendMicros = value.ReplySendMicros
		a.sample.LocalReceiveMicros = now
		a.replyBudget = value.HoldMicros
		a.stage = protocol.RTTCalibrationReply
		rtt, valid := m.resultLocked(a)
		if valid {
			go s.publishMeasurement(a, rtt, func(applied bool) { m.sendResult(a, applied) })
		} else {
			go m.sendResult(a, false)
		}
	case protocol.RTTCalibrationResult:
		if a.stage != protocol.RTTCalibrationReply {
			return ErrUnexpectedFrame
		}
		a.stage = protocol.RTTCalibrationResult
		if !value.Valid {
			m.finishLocked(a)
			return nil
		}
		a.sample.LocalReceiveMicros = value.ReplyReceiveMicros
		if rtt, valid := m.resultLocked(a); valid {
			go s.publishMeasurement(a, rtt, func(bool) { m.finish(a) })
		} else {
			m.finishLocked(a)
		}
	}
	return nil
}

// observeCancelLocked accepts withdrawal until the first Probe is built locally or received from the client.
func (m *measurementCoordinator) observeCancelLocked(id uint64, initiator bool) {
	if !initiator {
		// Only a client Cancel can overtake every Begin or retire a previously declined operation.
		if id >= m.lastPeerID {
			m.lastPeerID = id
			clear(m.declined)
		}
		if m.sealed {
			return
		}
	}
	a := m.active
	// The client seals when queuing Probes. Its writers may not have built any of them yet.
	if a == nil || a.id != id || initiator && !m.canRevokeLocked() {
		return
	}
	a.peerCanceled = true
	a.cancel()
}

// rejectBeginLocked declines preparation without acquiring a pause or failing a healthy lane.
func (m *measurementCoordinator) rejectBeginLocked(peer LaneRegistration, id uint64) {
	if m.declined == nil {
		m.declined = make(map[protocol.LaneID]bool)
	}
	m.declined[peer.LaneID] = true
	if peer.SendRTTCalibration != nil {
		peer.SendRTTCalibration(RTTCalibrationWrite{Build: func(uint64) (protocol.RTTCalibration, bool) {
			return protocol.RTTCalibration{Kind: protocol.RTTCalibrationReady, ID: id}, true
		}})
	}
}

// resultLocked validates timestamps and both fixed quiet budgets for the actual measured carrier.
func (m *measurementCoordinator) resultLocked(a *measurementAttempt) (uint64, bool) {
	if !m.usableLocked(a) {
		return 0, false
	}
	sample := a.sample
	mapping, err := clockmap.Estimate(sample)
	if err != nil || !ClockMappingUsable(mapping) {
		return 0, false
	}
	span := sample.LocalReceiveMicros - sample.LocalSendMicros
	processing := sample.RemoteSendMicros - sample.RemoteReceiveMicros
	if processing > span {
		return 0, false
	}
	rtt := max(1, span-processing)
	return rtt, rtt < a.replyBudget && span < a.probeBudget
}

// sendResult retains client quiet until the result completes the measured carrier write.
func (m *measurementCoordinator) sendResult(a *measurementAttempt, valid bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.ownsLocked(a) || a.ctx.Err() != nil {
		return
	}
	a.peer.SendRTTCalibration(RTTCalibrationWrite{
		Build: func(uint64) (protocol.RTTCalibration, bool) {
			m.mu.Lock()
			defer m.mu.Unlock()
			if !m.ownsLocked(a) || a.ctx.Err() != nil {
				return protocol.RTTCalibration{}, false
			}
			value := protocol.RTTCalibration{
				Kind:  protocol.RTTCalibrationResult,
				ID:    a.id,
				Valid: valid && m.usableLocked(a),
			}
			if value.Valid {
				value.ReplyReceiveMicros = a.sample.LocalReceiveMicros
			}
			a.stage = protocol.RTTCalibrationResult
			return value, true
		},
		Sent: func() { m.finish(a) },
	})
}

// finish retires only the matching operation.
func (m *measurementCoordinator) finish(a *measurementAttempt) {
	m.mu.Lock()
	m.finishLocked(a)
	m.mu.Unlock()
}

// finishLocked requests release without making another operation eligible before the Data gates reopen.
func (m *measurementCoordinator) finishLocked(a *measurementAttempt) {
	if !m.ownsLocked(a) {
		return
	}
	a.finished = true
	for _, member := range m.attempts {
		if !member.finished {
			return
		}
	}
	m.active.cancel()
}

// canRevokeLocked reports whether preparation can still end locally. Building a positive Ready on the server
// or a Probe on the client commits the whole operation, even if the write later fails.
func (m *measurementCoordinator) canRevokeLocked() bool {
	for _, member := range m.attempts {
		if member.probeBudget != 0 || !member.peer.RTTCalibrationInitiator && member.stage == protocol.RTTCalibrationReady {
			return false
		}
	}
	return true
}

// revokePreparation stops unexposed preparation, including a drain still in the scheduler queue.
func (m *measurementCoordinator) revokePreparation() {
	m.mu.Lock()
	m.revokePreparationLocked()
	m.mu.Unlock()
}

// revokePreparationLocked stops unexposed writers before the scheduler routes the withdrawal.
func (m *measurementCoordinator) revokePreparationLocked() bool {
	if m.active == nil || !m.canRevokeLocked() {
		return false
	}
	m.active.localWithdrawal = true
	m.active.cancel()
	return true
}

// shouldCancelLocked reports whether the peer may still be preparing and needs a single withdrawal.
func (m *measurementCoordinator) shouldCancelLocked() bool {
	a := m.active
	if a.peerCanceled {
		return false
	}
	if !a.peer.RTTCalibrationInitiator {
		// Revocation already checked that no writer built a positive Ready.
		return a.localWithdrawal
	}
	if !m.canRevokeLocked() {
		return false
	}
	for _, member := range m.attempts {
		if member.stage == protocol.RTTCalibrationBegin || member.peerReady {
			return true
		}
	}
	return false
}

// released charges actual pause time after Data reopens and returns the operation ID to cancel, or zero.
// The same mutex guards writer exposure. No queued Ready or Probe can become visible after this decision.
func (m *measurementCoordinator) released(a *measurementAttempt, cost time.Duration) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active != a {
		return 0
	}
	var cancelID uint64
	if m.shouldCancelLocked() {
		cancelID = a.id
	}
	m.nextAt = time.Now().Add(max(measurementRetryInterval, cost*measurementQuietRatio))
	m.active = nil
	clear(m.attempts)
	a.cancel()
	return cancelID
}
