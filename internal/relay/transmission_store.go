package relay

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/monotime"
	"github.com/aofei/wirehop/internal/packetqueue"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/retention"
	"github.com/aofei/wirehop/internal/wgpacket"
)

var (
	// ErrInvalidTransmissionStore indicates invalid lane transmission limits or state.
	ErrInvalidTransmissionStore = errors.New("invalid transmission store")
	// ErrInvalidTransmission indicates inconsistent retained packet metadata.
	ErrInvalidTransmission = errors.New("invalid transmission")
	// ErrInvalidDeliveryReport indicates cumulative progress that cannot describe the sent prefix.
	ErrInvalidDeliveryReport = errors.New("invalid delivery report")
)

// maximumRetainedDequeCapacity preserves a report batch plus in-flight progress without repeatedly growing and shrinking
// steady feedback windows. Larger lane high-water marks still shrink when occupancy falls.
const maximumRetainedDequeCapacity = 2 * reportFrameThreshold

// retainedTransmission is one assigned packet retained until parsing is reported or its generation is drained.
type retainedTransmission struct {
	packetID       uint64
	deadlineMicros uint64
	budget         *retention.Budget
	packet         datagram.Packet
	delivery       deliverySnapshot
	size           uint32
	// payloadBytes preserves real-transport proof after the sent payload expires.
	payloadBytes       uint16
	migrated           bool
	applicationLimited bool
}

// data builds the wire view while the transmission still owns its payload.
func (t *retainedTransmission) data() protocol.Data {
	deadline := t.deadlineMicros
	if t.packetID == 0 {
		deadline = 0
	}
	return protocol.Data{PacketID: t.packetID, DeadlineMicros: deadline, Payload: t.packet.Payload}
}

// deliverySnapshot anchors one transmission to the preceding delivery curve and send interval.
type deliverySnapshot struct {
	sentMicros      uint64
	firstSentMicros uint64
	deliveredMicros uint64
	deliveredBytes  uint64
}

// deliverySample measures bytes delivered over the longer corresponding send or acknowledgement interval.
type deliverySample struct {
	bytes              uint64
	intervalMicros     uint64
	applicationLimited bool
}

// deadlineAssessment summarizes retained deadline state in carrier order.
type deadlineAssessment struct {
	usefulDeadline time.Time
	usefulBytes    uint64
	// queuedDeadline and queuedBytes are independent optimistic bounds, not one packet's identity.
	queuedDeadline time.Time
	queuedBytes    uint64
	retained       bool
	atRisk         bool
}

// release returns a drained transmission's packet and aggregate retention ownership.
func (t *retainedTransmission) release() {
	t.releasePacket()
	if t.budget != nil {
		t.budget.Release(1, int(t.size))
		t.budget = nil
	}
}

// releasePacket relinquishes a transmission's retained packet ownership.
func (t *retainedTransmission) releasePacket() {
	t.packet.Release()
}

// transmissionDeque is a compacting first-in, first-out transmission sequence.
type transmissionDeque struct {
	// earliestDeadline bounds queued-entry or sent-payload expiry and is rebuilt when a scan is due.
	earliestDeadline uint64
	items            []retainedTransmission
	head             int
}

// peek returns the oldest transmission without removing it.
func (d *transmissionDeque) peek() (retainedTransmission, bool) {
	if d.head == len(d.items) {
		return retainedTransmission{}, false
	}
	return d.items[d.head], true
}

// push appends transmission to the deque.
func (d *transmissionDeque) push(transmission retainedTransmission) {
	d.items = append(d.items, transmission)
	if len(d.items) == 1 || transmission.deadlineMicros < d.earliestDeadline {
		d.earliestDeadline = transmission.deadlineMicros
	}
}

// pop removes and returns the oldest transmission from the nonempty deque.
func (d *transmissionDeque) pop() retainedTransmission {
	transmission := d.items[d.head]
	d.discardPrefix(1)
	return transmission
}

// discardPrefix clears consumed entries and compacts the remaining deque once.
func (d *transmissionDeque) discardPrefix(count int) {
	clear(d.items[d.head : d.head+count])
	d.head += count
	if d.head == len(d.items) {
		d.resetEmpty()
		return
	}
	d.compact()
}

// resetEmpty preserves ordinary reusable capacity while releasing an exceptional historical peak.
func (d *transmissionDeque) resetEmpty() {
	if cap(d.items) > maximumRetainedDequeCapacity {
		d.items = make([]retainedTransmission, 0, maximumRetainedDequeCapacity)
	} else {
		d.items = d.items[:0]
	}
	d.head = 0
	d.earliestDeadline = 0
}

// compact releases consumed capacity when enough of the backing slice is unused.
func (d *transmissionDeque) compact() {
	if d.head < 64 || d.head*2 < len(d.items) {
		return
	}
	remaining := len(d.items) - d.head
	copy(d.items, d.items[d.head:])
	clear(d.items[remaining:])
	d.items = d.items[:remaining]
	d.head = 0
	d.shrink()
}

// shrink releases exceptional capacity after the retained occupancy falls well below it.
func (d *transmissionDeque) shrink() {
	capacity := cap(d.items)
	if capacity <= maximumRetainedDequeCapacity || len(d.items) > capacity/4 {
		return
	}
	retainedCapacity := max(maximumRetainedDequeCapacity, len(d.items)*2)
	items := make([]retainedTransmission, len(d.items), retainedCapacity)
	copy(items, d.items)
	clear(d.items)
	d.items = items
}

// len returns the number of unconsumed transmissions.
func (d *transmissionDeque) len() int {
	return len(d.items) - d.head
}

// clear releases all retained transmission references.
func (d *transmissionDeque) clear() {
	clear(d.items)
	d.items = nil
	d.head = 0
	d.earliestDeadline = 0
}

// removeExpired removes queued transmissions at or beyond their local deadlines.
func (d *transmissionDeque) removeExpired(now time.Time) (int, int) {
	nowMicros := uint64(now.UnixMicro())
	if d.head == len(d.items) || nowMicros < d.earliestDeadline {
		return 0, 0
	}
	d.earliestDeadline = 0
	write := 0
	removedPackets := 0
	removedBytes := 0
	for read := d.head; read < len(d.items); read++ {
		transmission := d.items[read]
		if nowMicros >= transmission.deadlineMicros {
			removedPackets++
			removedBytes += int(transmission.size)
			d.items[read].releasePacket()
			continue
		}
		if write == 0 || transmission.deadlineMicros < d.earliestDeadline {
			d.earliestDeadline = transmission.deadlineMicros
		}
		d.items[write] = transmission
		write++
	}
	clear(d.items[write:])
	d.items = d.items[:write]
	d.head = 0
	if write == 0 {
		d.resetEmpty()
	} else {
		d.shrink()
	}
	return removedPackets, removedBytes
}

// releaseExpiredPayloads relinquishes obsolete sent payloads while preserving the cumulative-report prefix.
func (d *transmissionDeque) releaseExpiredPayloads(now time.Time) {
	nowMicros := uint64(now.UnixMicro())
	if d.head == len(d.items) || d.earliestDeadline == 0 || nowMicros < d.earliestDeadline {
		return
	}
	d.earliestDeadline = 0
	for index := d.head; index < len(d.items); index++ {
		transmission := &d.items[index]
		if transmission.packet.Payload == nil {
			continue
		}
		if nowMicros >= transmission.deadlineMicros {
			kind := transmission.packet.Kind
			transmission.releasePacket()
			transmission.packet.Kind = kind
			continue
		}
		if d.earliestDeadline == 0 || transmission.deadlineMicros < d.earliestDeadline {
			d.earliestDeadline = transmission.deadlineMicros
		}
	}
}

// each visits unconsumed transmissions in FIFO order until visit returns false.
func (d *transmissionDeque) each(visit func(retainedTransmission) bool) {
	for index := d.head; index < len(d.items); index++ {
		if !visit(d.items[index]) {
			return
		}
	}
}

// appendTo appends every unconsumed transmission to destination.
func (d *transmissionDeque) appendTo(destination []retainedTransmission) []retainedTransmission {
	return append(destination, d.items[d.head:]...)
}

// TransmissionStore owns queued and sent-unreported work for one lane generation.
type TransmissionStore struct {
	mu                      sync.Mutex
	limits                  packetqueue.Limits
	now                     func() time.Time
	control                 transmissionDeque
	normal                  transmissionDeque
	sent                    transmissionDeque
	unreportedSince         time.Time
	packets                 int
	bytes                   int
	budget                  *retention.Budget
	sentPackets             uint64
	sentBytes               uint64
	reportedPackets         uint64
	reportedBytes           uint64
	firstSentMicros         uint64
	deliveredMicros         uint64
	applicationLimitedUntil uint64
	deliveryWindow          uint64
	probeWindow             uint64
	admissionBlocked        bool
	measurementDrain        atomic.Bool
	measurementSupplyPaused bool
	measurementWindow       uint64
	// transportReported saturates at minimumTransportProofBytes and excludes capacity padding.
	transportReported atomic.Uint64
	writeBudget       atomic.Uint64
	backlogPackets    atomic.Int64
	backlogBytes      atomic.Uint64
	notify            chan struct{}
	admissionReady    chan<- struct{}
	done              chan struct{}
	closed            bool
}

// NewTransmissionStore returns an empty bounded store using the process wall clock for deadline decisions.
func NewTransmissionStore(limits packetqueue.Limits) (*TransmissionStore, error) {
	return newTransmissionStoreWithBudget(limits, time.Now, nil)
}

// NewTransmissionStoreWithBudget returns an empty store sharing an aggregate retention budget and deadline clock.
func NewTransmissionStoreWithBudget(limits packetqueue.Limits,
	budget *retention.Budget, now func() time.Time) (*TransmissionStore, error) {
	if budget == nil {
		return nil, ErrInvalidTransmissionStore
	}
	return newTransmissionStoreWithBudget(limits, now, budget)
}

// newTransmissionStore returns an empty bounded store with an injectable deadline clock.
func newTransmissionStore(limits packetqueue.Limits, now func() time.Time) (*TransmissionStore, error) {
	return newTransmissionStoreWithBudget(limits, now, nil)
}

// newTransmissionStoreWithBudget returns an empty store with optional aggregate retention accounting.
func newTransmissionStoreWithBudget(limits packetqueue.Limits, now func() time.Time,
	budget *retention.Budget) (*TransmissionStore, error) {
	if limits.Packets <= 0 || limits.Bytes <= 0 || limits.ControlPreemption || now == nil {
		return nil, ErrInvalidTransmissionStore
	}
	store := &TransmissionStore{
		limits: limits,
		now:    now,
		budget: budget,
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	store.deliveryWindow = min(uint64(limits.Bytes), initialDeliveryWindow)
	store.probeWindow = store.deliveryWindow
	return store, nil
}

// setDeliveryWindows publishes normal, padding, and measurement credit under the committed-prefix lock.
func (s *TransmissionStore) setDeliveryWindows(normal, probe, measurement uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setDeliveryWindowsLocked(normal, probe, measurement)
}

// setDeliveryWindowsLocked refreshes all windows while the caller holds s.mu.
func (s *TransmissionStore) setDeliveryWindowsLocked(normal, probe, measurement uint64) {
	s.deliveryWindow = normal
	s.probeWindow = probe
	if s.measurementSupplyPaused && !s.measurementDrain.Load() {
		s.measurementWindow = max(s.measurementWindow, measurement)
	}
	if s.control.len()+s.normal.len() > 0 {
		s.notifyLocked()
	}
}

// push retains one transmission when all limits and invariants permit it.
func (s *TransmissionStore) push(transmission retainedTransmission) error {
	return s.pushAt(transmission, s.now())
}

// pushAt retains one transmission when all limits and invariants permit it at now.
func (s *TransmissionStore) pushAt(transmission retainedTransmission, now time.Time) error {
	size, err := protocol.DataFrameSize(transmission.data())
	if err != nil || transmission.deadlineMicros == 0 || transmission.migrated && transmission.packet.Kind != wgpacket.TransportData {
		return ErrInvalidTransmission
	}
	if transmission.packetID == 0 {
		if transmission.packet.Kind != wgpacket.NonWireGuard {
			return ErrInvalidTransmission
		}
	} else if !transmission.packet.Kind.Accepted() || wgpacket.Classify(transmission.packet.Payload) != transmission.packet.Kind {
		return ErrInvalidTransmission
	}
	return s.pushValidatedAt(transmission, size, now)
}

// pushValidatedAt admits a transmission whose packet metadata and encoded size have already been validated.
func (s *TransmissionStore) pushValidatedAt(transmission retainedTransmission, size int, now time.Time) error {
	transmission.size = uint32(size)
	transmission.payloadBytes = uint16(len(transmission.packet.Payload))
	if transmission.budget != nil && transmission.budget != s.budget {
		return ErrInvalidTransmission
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return packetqueue.ErrClosed
	}
	if uint64(now.UnixMicro()) >= transmission.deadlineMicros {
		return packetqueue.ErrExpired
	}
	reclaimedExpired := false
	if s.packets == s.limits.Packets || size > s.limits.Bytes-s.bytes {
		s.removeExpiredQueuedLocked(now)
		reclaimedExpired = true
	}
	if s.packets == s.limits.Packets || size > s.limits.Bytes-s.bytes {
		return packetqueue.ErrFull
	}
	if transmission.budget == nil && s.budget != nil {
		if !s.budget.Reserve(1, size) {
			if !reclaimedExpired {
				s.removeExpiredQueuedLocked(now)
			}
			if !s.budget.Reserve(1, size) {
				return packetqueue.ErrFull
			}
		}
		transmission.budget = s.budget
	}
	if transmission.packet.Kind.Control() {
		s.control.push(transmission)
	} else {
		s.normal.push(transmission)
	}
	s.addBacklogLocked(1, size)
	s.notifyLocked()
	return nil
}

// takeBatch moves an available write-order batch into the sent prefix and retains its packet buffers for the caller.
// targetBytes is a soft writer budget. A positive recordBytes lets the bounded preview prefer a complete-frame prefix.
func (s *TransmissionStore) takeBatch(destination []protocol.Data, ownership []datagram.Packet, targetBytes, recordBytes int) (int, error) {
	if len(destination) == 0 || len(ownership) < len(destination) || targetBytes <= 0 {
		return 0, ErrInvalidTransmissionStore
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, packetqueue.ErrClosed
	}
	if s.measurementDrain.Load() {
		return 0, packetqueue.ErrEmpty
	}
	if s.control.len()+s.normal.len() == 0 {
		return 0, packetqueue.ErrEmpty
	}
	now := s.now()
	sentMicros := uint64(now.UnixMicro())
	count := 0
	bytes := 0
	for count < len(destination) && bytes < targetBytes {
		source, size, padding := s.nextQueuedLocked(sentMicros)
		if source == nil {
			break
		}
		if recordBytes > 0 && count > 0 && size > recordBytes-bytes {
			if bytes <= recordBytes && s.preferRecordPrefixLocked(len(destination)-count, targetBytes, recordBytes, bytes, sentMicros) {
				break
			}
			recordBytes = 0
		}
		if s.sentPackets == math.MaxUint64 || uint64(size) > math.MaxUint64-s.sentBytes {
			if count == 0 {
				return 0, ErrCounterExhausted
			}
			break
		}
		window := s.deliveryWindow
		if padding {
			window = s.probeWindow
		}
		if s.measurementSupplyPaused {
			window = max(window, s.measurementWindow)
		}
		committed := s.sentBytes - s.reportedBytes
		if committed != 0 && (committed >= window || uint64(size) > window-committed) {
			break
		}
		transmission := source.pop()
		if s.sent.len() == 0 {
			s.unreportedSince = now
			s.firstSentMicros = sentMicros
			s.deliveredMicros = sentMicros
			s.sent.earliestDeadline = transmission.deadlineMicros
		} else if s.sent.earliestDeadline == 0 || transmission.deadlineMicros < s.sent.earliestDeadline {
			s.sent.earliestDeadline = transmission.deadlineMicros
		}
		transmission.delivery = deliverySnapshot{
			sentMicros: sentMicros, firstSentMicros: s.firstSentMicros,
			deliveredMicros: s.deliveredMicros, deliveredBytes: s.reportedBytes,
		}
		s.sent.items = append(s.sent.items, transmission)
		s.sentPackets++
		s.sentBytes += uint64(transmission.size)
		destination[count] = transmission.data()
		ownership[count] = transmission.packet.Retain()
		count++
		bytes += int(transmission.size)
	}
	if count == 0 {
		return 0, packetqueue.ErrEmpty
	}
	// Preserve supply state with the committed batch. Later queue arrivals cannot reclassify its samples.
	window := s.deliveryWindow
	constrained := s.packets >= s.limits.Packets/2+s.limits.Packets%2 ||
		uint64(s.bytes) >= window/2+window%2
	if !constrained {
		s.applicationLimitedUntil = s.sentPackets
	}
	limited := s.measurementSupplyPaused || s.reportedPackets < s.applicationLimitedUntil
	for index := len(s.sent.items) - count; index < len(s.sent.items); index++ {
		s.sent.items[index].applicationLimited = limited
	}
	s.notifyAdmissionLocked()
	if s.control.len()+s.normal.len() > 0 {
		s.notifyLocked()
	}
	return count, nil
}

// preferRecordPrefixLocked estimates whether one record's committed prefix packs better than ordinary coalescing.
// Its bounded suffix preview does not change queues or simulate flight credit. takeBatch enforces admission limits.
func (s *TransmissionStore) preferRecordPrefixLocked(frames, targetBytes, recordBytes, prefixBytes int, nowMicros uint64) bool {
	bytes, inspected := prefixBytes, 0
preview:
	for _, source := range [2]*transmissionDeque{&s.control, &s.normal} {
		for index := source.head; index < len(source.items); index++ {
			if inspected == frames || bytes >= targetBytes {
				break preview
			}
			inspected++
			transmission := &source.items[index]
			if nowMicros >= transmission.deadlineMicros {
				continue
			}
			bytes += int(transmission.size)
		}
	}
	records := (bytes-1)/recordBytes + 1
	return prefixBytes*records > bytes
}

// nextQueuedLocked returns the next live queue with its encoded frame size and padding status.
func (s *TransmissionStore) nextQueuedLocked(nowMicros uint64) (*transmissionDeque, int, bool) {
	for {
		source := &s.control
		if source.len() == 0 {
			source = &s.normal
		}
		if source.len() == 0 {
			return nil, 0, false
		}
		queued := &source.items[source.head]
		if nowMicros < queued.deadlineMicros {
			return source, int(queued.size), queued.packetID == 0
		}
		expired := source.pop()
		expired.releasePacket()
		s.releaseBacklogLocked(1, int(expired.size))
	}
}

// acknowledgeLocked releases and samples the exact cumulative sent prefix while the caller holds s.mu.
func (s *TransmissionStore) acknowledgeLocked(packets, receiveMicros uint64) (deliverySample, bool, error) {
	if s.closed || packets < s.reportedPackets {
		return deliverySample{}, true, nil
	}
	if packets == s.reportedPackets {
		return deliverySample{}, false, nil
	}
	deltaPackets := packets - s.reportedPackets
	if deltaPackets > uint64(s.sent.len()) || packets > s.sentPackets {
		return deliverySample{}, false, ErrInvalidDeliveryReport
	}
	acknowledged := s.sent.items[s.sent.head : s.sent.head+int(deltaPackets)]
	last := acknowledged[len(acknowledged)-1]
	delivery := last.delivery
	var releasedBytes uint64
	var transportBytes uint64
	needTransportProof := s.transportReported.Load() < minimumTransportProofBytes
	for index := range acknowledged {
		releasedBytes += uint64(acknowledged[index].size)
		if needTransportProof && acknowledged[index].packet.Kind == wgpacket.TransportData {
			transportBytes += uint64(acknowledged[index].payloadBytes)
		}
		acknowledged[index].releasePacket()
	}
	if needTransportProof {
		s.transportReported.Store(min(minimumTransportProofBytes, s.transportReported.Load()+transportBytes))
	}
	bytes := s.reportedBytes + releasedBytes
	var sample deliverySample
	if receiveMicros > s.deliveredMicros && receiveMicros >= delivery.sentMicros && delivery.sentMicros >= delivery.firstSentMicros {
		sample = deliverySample{
			bytes:              bytes - delivery.deliveredBytes,
			intervalMicros:     max(receiveMicros-delivery.deliveredMicros, delivery.sentMicros-delivery.firstSentMicros),
			applicationLimited: last.applicationLimited,
		}
	}
	s.sent.discardPrefix(len(acknowledged))
	if s.sent.len() == 0 {
		s.unreportedSince = time.Time{}
	}
	s.reportedPackets = packets
	s.reportedBytes = bytes
	s.firstSentMicros = delivery.sentMicros
	s.deliveredMicros = max(s.deliveredMicros, receiveMicros)
	s.releaseBacklogLocked(len(acknowledged), int(releasedBytes))
	return sample, false, nil
}

// backlog returns the current queued and sent-unreported packet and byte totals.
func (s *TransmissionStore) backlog() (int, uint64) {
	return int(s.backlogPackets.Load()), s.backlogBytes.Load()
}

// deliveryBacklog returns unsent and total retained encoded bytes from one snapshot, or zero after generation drain.
func (s *TransmissionStore) deliveryBacklog() (uint64, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, 0
	}
	retained := uint64(s.bytes)
	return retained - (s.sentBytes - s.reportedBytes), retained
}

// hasProbe reports whether the queued or sent prefix already contains capacity padding.
func (s *TransmissionStore) hasProbe() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	found := false
	visit := func(transmission retainedTransmission) bool {
		found = transmission.packetID == 0
		return !found
	}
	s.sent.each(visit)
	if !found {
		s.normal.each(visit)
	}
	return found
}

// canAccept reports whether current retained work leaves capacity for one encoded frame.
func (s *TransmissionStore) canAccept(frameBytes uint64) bool {
	packets, bytes := s.backlog()
	select {
	case <-s.done:
		return false
	default:
	}
	if packets >= s.limits.Packets || bytes > uint64(s.limits.Bytes) {
		return false
	}
	return frameBytes <= uint64(s.limits.Bytes)-bytes
}

// canAcceptQueued checks capacity and records queued pressure for a local wake. An empty queue permits one larger frame.
func (s *TransmissionStore) canAcceptQueued(frameBytes, limit uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.packets >= s.limits.Packets || s.bytes > s.limits.Bytes ||
		frameBytes > uint64(s.limits.Bytes-s.bytes) {
		return false
	}
	queued := uint64(s.bytes) - (s.sentBytes - s.reportedBytes)
	accepted := queued == 0 || queued <= limit && frameBytes <= limit-queued
	s.admissionBlocked = !accepted
	return accepted
}

// atRisk reports whether retained work is predicted to miss a deadline in carrier order.
func (s *TransmissionStore) atRisk(now time.Time, delay func(uint64) uint64) bool {
	return s.assessDeadlines(now, delay).atRisk
}

// expire releases overdue queued entries and sent payloads, and returns the start of outstanding carrier progress.
func (s *TransmissionStore) expire(now time.Time) (time.Time, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeExpiredQueuedLocked(now)
	s.sent.releaseExpiredPayloads(now)
	first, ok := s.sent.peek()
	if !ok {
		return time.Time{}, 0
	}
	return s.unreportedSince, uint64(first.size)
}

// assessDeadlines reclaims expiry and evaluates retained work in carrier order while holding the store lock.
func (s *TransmissionStore) assessDeadlines(now time.Time, delay func(uint64) uint64) deadlineAssessment {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return deadlineAssessment{}
	}
	s.removeExpiredQueuedLocked(now)
	s.sent.releaseExpiredPayloads(now)
	var assessment deadlineAssessment
	prefixBytes := uint64(0)
	nowMicros := uint64(now.UnixMicro())
	queued := false
	visit := func(transmission retainedTransmission) bool {
		prefixBytes += uint64(transmission.size)
		if transmission.packetID == 0 {
			return true
		}
		assessment.retained = true
		if queued && transmission.packet.Kind == wgpacket.TransportData && !transmission.migrated {
			if assessment.queuedDeadline.IsZero() || transmission.deadlineMicros > uint64(assessment.queuedDeadline.UnixMicro()) {
				assessment.queuedDeadline = monotime.Time(transmission.deadlineMicros)
			}
			if assessment.queuedBytes == 0 || uint64(transmission.size) < assessment.queuedBytes {
				assessment.queuedBytes = uint64(transmission.size)
			}
		}
		if transmission.packet.Kind == wgpacket.TransportData && !transmission.migrated && nowMicros < transmission.deadlineMicros &&
			(assessment.usefulDeadline.IsZero() || transmission.deadlineMicros < uint64(assessment.usefulDeadline.UnixMicro())) {
			assessment.usefulDeadline = monotime.Time(transmission.deadlineMicros)
			assessment.usefulBytes = uint64(transmission.size)
		}
		if assessment.atRisk {
			return true
		}
		if nowMicros >= transmission.deadlineMicros || delay(prefixBytes) >= transmission.deadlineMicros-nowMicros {
			assessment.atRisk = true
		}
		return true
	}
	if s.sent.earliestDeadline != 0 {
		s.sent.each(visit)
	} else {
		// Expired payloads leave a charged prefix but no useful deadline to search for.
		prefixBytes = s.sentBytes - s.reportedBytes
		s.sent.each(func(transmission retainedTransmission) bool {
			if transmission.packetID == 0 {
				return true
			}
			assessment.retained = true
			assessment.atRisk = true
			return false
		})
	}
	s.control.each(visit)
	queued = true
	s.normal.each(visit)
	return assessment
}

// transferQueuedTo moves useful unsent transport once without changing either committed prefix or aggregate ownership.
// The caller supplies distinct stores and serializes transfers through their scheduler, preventing reversed lock order.
// The delay callback must use the supplied locked destination backlog without taking either store's mutex.
func (s *TransmissionStore) transferQueuedTo(destination *TransmissionStore, now time.Time,
	delay func(frameBytes, queuedBytes, backlogBytes uint64) uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	destination.mu.Lock()
	defer destination.mu.Unlock()
	if s.closed || destination.closed || s.measurementDrain.Load() || destination.measurementDrain.Load() || s.budget != destination.budget {
		return 0
	}
	s.removeExpiredQueuedLocked(now)
	destination.removeExpiredQueuedLocked(now)
	nowMicros := uint64(now.UnixMicro())
	write, moved := 0, 0
	s.normal.earliestDeadline = 0
	for read := s.normal.head; read < len(s.normal.items); read++ {
		transmission := s.normal.items[read]
		if transmission.packet.Kind == wgpacket.TransportData && !transmission.migrated {
			size := uint64(transmission.size)
			backlog := uint64(destination.bytes)
			queuedBytes := backlog - (destination.sentBytes - destination.reportedBytes)
			if destination.packets < destination.limits.Packets && size <= uint64(destination.limits.Bytes-destination.bytes) &&
				delay(size, queuedBytes, backlog) < transmission.deadlineMicros-nowMicros {
				transmission.migrated = true
				destination.normal.push(transmission)
				s.addBacklogLocked(-1, -int(size))
				destination.addBacklogLocked(1, int(size))
				moved++
				continue
			}
		}
		if write == 0 || transmission.deadlineMicros < s.normal.earliestDeadline {
			s.normal.earliestDeadline = transmission.deadlineMicros
		}
		s.normal.items[write] = transmission
		write++
	}
	clear(s.normal.items[write:])
	s.normal.items = s.normal.items[:write]
	s.normal.head = 0
	if write == 0 {
		s.normal.resetEmpty()
	} else {
		s.normal.shrink()
	}
	if moved > 0 {
		destination.notifyLocked()
		if s.control.len()+s.normal.len() > 0 {
			s.notifyLocked()
		}
	}
	return moved
}

// drain closes the generation and returns every queued or sent-unreported transmission.
func (s *TransmissionStore) drain() []retainedTransmission {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	close(s.done)
	retained := make([]retainedTransmission, 0, s.packets)
	retained = s.sent.appendTo(retained)
	retained = s.control.appendTo(retained)
	retained = s.normal.appendTo(retained)
	s.sent.clear()
	s.unreportedSince = time.Time{}
	s.control.clear()
	s.normal.clear()
	s.packets = 0
	s.bytes = 0
	s.backlogPackets.Store(0)
	s.backlogBytes.Store(0)
	return retained
}

// Ready returns a coalesced notification to retry queued work.
func (s *TransmissionStore) Ready() <-chan struct{} {
	return s.notify
}

// Done closes when the generation store is drained.
func (s *TransmissionStore) Done() <-chan struct{} {
	return s.done
}

// removeExpiredQueuedLocked releases expired work that has not entered the carrier order.
func (s *TransmissionStore) removeExpiredQueuedLocked(now time.Time) {
	removedPackets, removedBytes := s.control.removeExpired(now)
	normalPackets, normalBytes := s.normal.removeExpired(now)
	removedPackets += normalPackets
	removedBytes += normalBytes
	if removedPackets > 0 {
		s.releaseBacklogLocked(removedPackets, removedBytes)
		if s.control.len()+s.normal.len() > 0 {
			s.notifyLocked()
		}
	}
}

// releaseBacklogLocked updates store accounting and releases aggregate retained capacity.
func (s *TransmissionStore) releaseBacklogLocked(packets, bytes int) {
	s.addBacklogLocked(-packets, -bytes)
	if s.budget != nil {
		s.budget.Release(packets, bytes)
	}
}

// addBacklogLocked updates exact and atomic backlog accounting.
func (s *TransmissionStore) addBacklogLocked(packets, bytes int) {
	s.packets += packets
	s.bytes += bytes
	s.backlogPackets.Store(int64(s.packets))
	s.backlogBytes.Store(uint64(s.bytes))
	if packets < 0 {
		s.notifyAdmissionLocked()
	}
}

// notifyAdmissionLocked coalesces retries after queued or retained work shrinks without blocking the carrier writer.
func (s *TransmissionStore) notifyAdmissionLocked() {
	if !s.admissionBlocked {
		return
	}
	s.admissionBlocked = false
	select {
	case s.admissionReady <- struct{}{}:
	default:
	}
}

// notifyLocked publishes a queued-work retry notification without blocking the caller.
func (s *TransmissionStore) notifyLocked() {
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// beginMeasurementSupplyPause preserves finite-supply provenance while the accepted ingress cut drains.
// Publishing drain credit wakes a writer that has already exhausted ordinary flight credit.
func (s *TransmissionStore) beginMeasurementSupplyPause(window uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.measurementWindow = window
	s.markMeasurementLimitedLocked()
	if s.control.len()+s.normal.len() > 0 {
		s.notifyLocked()
	}
}

// markMeasurementLimitedLocked protects capacity samples from intentional admission pauses.
func (s *TransmissionStore) markMeasurementLimitedLocked() {
	s.measurementSupplyPaused = true
	for index := s.sent.head; index < len(s.sent.items); index++ {
		s.sent.items[index].applicationLimited = true
	}
}

// beginMeasurementPause closes the DATA gate after all previously accepted queued work has been written.
func (s *TransmissionStore) beginMeasurementPause() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.measurementDrain.Store(true)
	s.markMeasurementLimitedLocked()
}

// endMeasurementPause resumes supply and preserves provenance through the first post-resume report.
func (s *TransmissionStore) endMeasurementPause() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.measurementDrain.Store(false)
	if s.measurementSupplyPaused {
		s.measurementSupplyPaused = false
		s.measurementWindow = 0
		s.applicationLimitedUntil = saturatingAdd(s.sentPackets, 1)
	}
	if s.control.len()+s.normal.len() > 0 {
		s.notifyLocked()
	}
}

// hasQueuedData reports accepted application work without treating padding probes as user packets.
func (s *TransmissionStore) hasQueuedData() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, queue := range []*transmissionDeque{&s.control, &s.normal} {
		for index := queue.head; index < len(queue.items); index++ {
			if queue.items[index].packetID != 0 {
				return true
			}
		}
	}
	return false
}

// sentEmpty reports whether every data frame committed before the timing pause has been parsed by the peer.
func (s *TransmissionStore) sentEmpty() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sent.len() == 0
}
