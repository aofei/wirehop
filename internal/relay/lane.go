package relay

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aofei/wirehop/internal/carrier"
	"github.com/aofei/wirehop/internal/clockmap"
	"github.com/aofei/wirehop/internal/datagram"
	"github.com/aofei/wirehop/internal/monotime"
	"github.com/aofei/wirehop/internal/packetqueue"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/wgpacket"
)

var (
	// ErrInvalidLane indicates missing resources or invalid lane generation metadata.
	ErrInvalidLane = errors.New("invalid relay lane")

	// ErrInvalidWireGuardPacket indicates a data frame without a structurally valid WireGuard packet.
	ErrInvalidWireGuardPacket = errors.New("invalid WireGuard packet")

	// ErrRemoteClosed indicates an intentional close received from the relay peer.
	ErrRemoteClosed = errors.New("relay session closed by peer")

	// ErrPingTimeout indicates that a written timing request remained pending while the lane stopped receiving frames.
	ErrPingTimeout = errors.New("lane ping timed out without receive progress")

	// ErrPingIDExhausted requires a new lane generation before sending another Ping.
	ErrPingIDExhausted = errors.New("lane ping ID exhausted")

	// ErrUnexpectedPong indicates a response that does not match the sole outstanding timing request.
	ErrUnexpectedPong = errors.New("unexpected lane pong")

	// ErrClockSyncRequired indicates that the first client frame was not ClockSync.
	ErrClockSyncRequired = errors.New("initial clock sync required")

	// ErrUnexpectedFrame indicates a valid frame type used outside its protocol phase.
	ErrUnexpectedFrame = errors.New("unexpected in-session frame")

	// ErrLaneAbandoned marks scheduler cancellation that must discard the generation's buffered carrier bytes.
	ErrLaneAbandoned = errors.New("relay lane abandoned")
)

// carrierAborter performs an abortive close for stale carrier generations.
type carrierAborter interface {
	Abort() error
}

// gracefulCloser performs a bounded carrier handshake on orderly session shutdown.
type gracefulCloser interface {
	CloseGracefully() error
}

// RemoteError preserves one machine-readable in-session error received from the peer.
type RemoteError protocol.ErrorInfo

// Error returns stable remote metadata without exposing the peer's diagnostic text.
func (e *RemoteError) Error() string {
	return "remote relay error " + protocol.ErrorInfo(*e).String()
}

const (
	// defaultControlCapacity bounds pending internally generated control writes.
	defaultControlCapacity = 64

	// defaultReportInterval bounds the delay before reporting new lane progress.
	defaultReportInterval = 25 * time.Millisecond

	// reportFrameThreshold triggers feedback before the maximum delay under frame-dense load.
	reportFrameThreshold = 256

	// reportByteThreshold triggers feedback before the maximum delay under byte-dense load.
	reportByteThreshold = 256 * 1024

	// defaultUDPWriteTimeout bounds one local UDP delivery operation.
	defaultUDPWriteTimeout = time.Second

	// defaultPingInterval refreshes lane-local RTT without material background traffic.
	defaultPingInterval = time.Second

	// maximumIdlePingInterval bounds timing-request backoff without real data writes.
	maximumIdlePingInterval = 15 * time.Second

	// defaultPingTimeout bounds idle black-hole detection without reacting to one delayed response.
	defaultPingTimeout = 10 * time.Second

	// defaultCarrierWriteTimeout bounds one blocked stream or WebSocket write operation.
	defaultCarrierWriteTimeout = 10 * time.Second

	// maximumDataBatchFrames bounds nonblocking carrier write coalescing.
	maximumDataBatchFrames = carrier.MaximumBatchFrames

	// targetDataBatchBytes stops nonblocking coalescing after a compact write budget.
	targetDataBatchBytes = 64 * 1024

	// maximumConsecutiveControlFrames bounds internal-control priority by frame count while data is ready.
	maximumConsecutiveControlFrames = 8

	// protocolErrorWriteTimeout bounds best-effort rejection before a violating lane closes.
	protocolErrorWriteTimeout = 200 * time.Millisecond
)

// AdmissionTiming holds the server timestamps sent in one lane generation's admission response.
type AdmissionTiming struct {
	ReceiveMicros uint64
	SendMicros    uint64
}

// LaneConfig contains the resources and immutable identity for one connection generation.
type LaneConfig struct {
	Carrier  carrier.Conn
	Receiver *Receiver
	Store    *TransmissionStore
	Clock    Clock
	Observer LaneObserver

	// CloseSession ends a server session on client shutdown or a session-wide Error. Clients leave it nil to
	// reject incoming CloseSession frames and handle errors through the supervisor.
	CloseSession func()

	LaneID     protocol.LaneID
	Generation uint64

	// InitialTiming supplies the client's first ClockSync frame and initial feedback interval.
	InitialTiming *clockmap.Sample

	AdmissionTiming  AdmissionTiming
	ClockSyncTimeout time.Duration
	ClockSynced      func()
	ControlCapacity  int
	ReportInterval   time.Duration
	PingInterval     time.Duration
	PingTimeout      time.Duration
	WriteTimeout     time.Duration
}

// Lane runs one full-duplex carrier generation with one carrier writer.
type Lane struct {
	carrier           carrier.Conn
	receiver          *Receiver
	store             *TransmissionStore
	clock             Clock
	observer          LaneObserver
	closeSession      func()
	laneID            protocol.LaneID
	generation        uint64
	admissionTiming   AdmissionTiming
	clockSyncTimeout  time.Duration
	clockSynced       func()
	control           chan controlWrite
	pong              chan controlWrite
	reportInterval    time.Duration
	pingInterval      time.Duration
	pingTimeout       time.Duration
	writeTimeout      time.Duration
	activeData        atomic.Bool
	exposedPingID     atomic.Uint64
	reportRTTMicros   atomic.Uint64
	controlBatch      [maximumConsecutiveControlFrames]protocol.Frame
	dataBatch         [maximumDataBatchFrames]protocol.Data
	dataOwnership     [maximumDataBatchFrames]datagram.Packet
	dataRecordBytes   int
	progress          deliveryProgress
	pingMu            sync.Mutex
	pendingPingID     uint64
	pendingPingAt     time.Time
	pendingPingMicros uint64
	pendingPingBuilt  bool
	lastControlAt     time.Time
	pingChanged       chan struct{}

	// reportResult belongs to the serial carrier reader and is discarded when that reader exits.
	reportResult chan error
}

// controlWrite builds a control frame immediately before the carrier writer sends it.
type controlWrite struct {
	build func(uint64) (protocol.Frame, error)
	sent  func()
}

// deliveryProgress stores cumulative parse progress for one incoming lane generation.
type deliveryProgress struct {
	mu                 sync.Mutex
	dataBytes          uint64
	dataFrames         uint64
	pingID             uint64
	parsedAt           time.Time
	firstChangedAt     time.Time
	eager              bool
	revision           uint64
	reported           uint64
	reportedDataBytes  uint64
	reportedDataFrames uint64
	pendingRevision    uint64
	pendingAt          time.Time
	notify             chan struct{}
}

// NewLane validates config and returns one relay lane generation.
func NewLane(config LaneConfig) (*Lane, error) {
	if config.Carrier == nil || config.Receiver == nil || config.Store == nil || config.Clock == nil ||
		config.Observer == nil || config.LaneID.IsZero() || config.Generation == 0 {
		return nil, ErrInvalidLane
	}
	if config.ControlCapacity == 0 {
		config.ControlCapacity = defaultControlCapacity
	}
	if config.ReportInterval == 0 {
		config.ReportInterval = defaultReportInterval
	}
	if config.PingInterval == 0 {
		config.PingInterval = defaultPingInterval
	}
	if config.PingTimeout == 0 {
		config.PingTimeout = defaultPingTimeout
	}
	if config.WriteTimeout == 0 {
		config.WriteTimeout = defaultCarrierWriteTimeout
	}
	if config.ControlCapacity < 1 || config.ReportInterval <= 0 || config.PingInterval <= 0 ||
		config.PingTimeout <= config.PingInterval || config.WriteTimeout <= 0 || config.ClockSyncTimeout < 0 {
		return nil, ErrInvalidLane
	}
	dataRecordBytes := carrier.DataRecordSize(config.Carrier)
	lane := &Lane{
		carrier:          config.Carrier,
		receiver:         config.Receiver,
		store:            config.Store,
		clock:            config.Clock,
		observer:         config.Observer,
		closeSession:     config.CloseSession,
		laneID:           config.LaneID,
		generation:       config.Generation,
		admissionTiming:  config.AdmissionTiming,
		clockSyncTimeout: config.ClockSyncTimeout,
		clockSynced:      config.ClockSynced,
		control:          make(chan controlWrite, config.ControlCapacity),
		pong:             make(chan controlWrite, 1),
		reportInterval:   config.ReportInterval,
		pingInterval:     config.PingInterval,
		pingTimeout:      config.PingTimeout,
		writeTimeout:     config.WriteTimeout,
		dataRecordBytes:  dataRecordBytes,
		progress:         deliveryProgress{notify: make(chan struct{}, 1)},
		pingChanged:      make(chan struct{}, 1),
	}
	if timing := config.InitialTiming; timing != nil {
		frame, err := protocol.MarshalClockSync(protocol.ClockSync{
			ClientSendMicros:    timing.LocalSendMicros,
			ClientReceiveMicros: timing.LocalReceiveMicros,
		})
		if err != nil {
			return nil, err
		}
		// The writer sends ClockSync alone before reusing the batch for queued controls.
		lane.controlBatch[0] = frame
		lane.reportRTTMicros.Store(adjustedRTTMicros(*timing))
	}
	return lane, nil
}

// Run serves one generation. A successful local terminal write returns nil. A peer violation still returns the
// original read error after the best-effort Error response. A terminal frame parsed on a live generation takes
// precedence over a concurrent write failure and any cancellation by the session close callback.
func (l *Lane) Run(ctx context.Context) error {
	parent := ctx
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	type result struct {
		err    error
		writer bool
	}
	results := make(chan result, 4)
	var workers sync.WaitGroup
	start := func(run func(context.Context) error, writer bool) {
		workers.Go(func() {
			results <- result{err: run(ctx), writer: writer}
		})
	}
	start(l.write, true)
	// A failed write can start teardown while the reader still holds a complete batch. Only the reader records
	// the peer's decision, and Run consumes it after all workers exit. A retired generation has no such authority.
	var terminal error
	workers.Go(func() {
		err := l.read(ctx)
		remote, _ := err.(*RemoteError)
		endSession := false
		if (err == ErrRemoteClosed || remote != nil) && parent.Err() == nil {
			terminal = err
			endSession = err == ErrRemoteClosed || remote.Disposition.EndsSession()
		}
		// Publish the read outcome before session cancellation can make another worker report an orderly stop.
		results <- result{err: err}
		if endSession && l.closeSession != nil {
			l.closeSession()
		}
	})
	start(l.report, false)
	start(l.ping, false)
	first := <-results
	err := first.err
	if IsProtocolViolation(err) {
		l.reportProtocolViolation(parent, err)
	}
	cancel()
	// A stalled carrier cannot reliably drain queued bytes or a TLS close notification.
	// Neither a clock-sync read deadline nor an idle writer waking on parent expiry is a write timeout.
	abort := errors.Is(context.Cause(parent), ErrLaneAbandoned) || errors.Is(err, monotime.ErrResumed) ||
		errors.Is(err, ErrPingTimeout)
	if first.writer && parent.Err() == nil {
		if networkErr, ok := errors.AsType[net.Error](err); ok && networkErr.Timeout() {
			abort = true
		}
	}
	// A terminal write can race the supervisor's cancellation. Other lanes may see the store close first.
	orderly := err == nil || err == ErrRemoteClosed ||
		context.Cause(parent) == context.Canceled && (err == context.Canceled || err == ErrLaneAbandoned)
	if aborter, ok := l.carrier.(carrierAborter); ok && abort {
		aborter.Abort()
	} else if closer, ok := l.carrier.(gracefulCloser); ok && orderly {
		closer.CloseGracefully()
	} else {
		l.carrier.Close()
	}
	workers.Wait()
	if terminal != nil {
		return terminal
	}
	if parent.Err() != nil {
		return context.Cause(parent)
	}
	return err
}

// reportProtocolViolation attempts to send a bounded RejectLane error before carrier teardown.
func (l *Lane) reportProtocolViolation(parent context.Context, violation error) {
	frame, err := protocol.MarshalErrorFrame(protocol.ErrorInfo{
		Code:        protocol.ErrorProtocolViolation,
		Disposition: protocol.RejectLane,
		Diagnostic:  violation.Error(),
	})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, protocolErrorWriteTimeout)
	defer cancel()
	written := make(chan struct{})
	if !l.SendControl(frame, func() { close(written) }) {
		return
	}
	select {
	case <-ctx.Done():
	case <-written:
	}
}

// ping periodically queues one lane-local timing request.
func (l *Lane) ping(ctx context.Context) error {
	resume := monotime.NewResumeDetector(l.clock.NowMicros)
	phase := lanePhase(l.laneID, l.generation, l.pingInterval/4)
	nextPingAt := time.Now().Add(phase)
	timer := time.NewTimer(phase)
	defer timer.Stop()
	interval := l.pingInterval
	maximumInterval := max(l.pingInterval, maximumIdlePingInterval)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		case <-l.pingChanged:
		}

		now := time.Now()
		if resume.Resumed() {
			return monotime.ErrResumed
		}
		if l.activeData.Load() {
			activePingAt := now.Add(l.pingInterval)
			if activePingAt.Before(nextPingAt) {
				nextPingAt = activePingAt
			}
		}
		if pending, remaining := l.pingState(now); pending {
			if remaining <= 0 {
				return ErrPingTimeout
			}
			timer.Reset(remaining)
			continue
		}
		if now.Before(nextPingAt) {
			timer.Reset(nextPingAt.Sub(now))
			continue
		}

		// With no Ping pending, only requests exposed by the writer have consumed an ID.
		last := l.exposedPingID.Load()
		if last == ^uint64(0) {
			return ErrPingIDExhausted
		}
		id := last + 1
		request := controlWrite{
			build: func(sendMicros uint64) (protocol.Frame, error) {
				l.recordPingSend(id, sendMicros)
				return protocol.MarshalTimingPing(protocol.TimingPing{ID: id})
			},
			sent: func() { l.recordPingWritten(id, time.Now()) },
		}
		if l.activeData.Swap(false) {
			interval = l.pingInterval
		} else {
			interval = nextIdleInterval(interval, maximumInterval)
		}
		l.startPing(id)
		select {
		case l.control <- request:
		default:
			l.cancelPing(id)
			interval = l.pingInterval
		}
		nextPingAt = now.Add(interval)
		timer.Reset(l.pingInterval)
	}
}

// pingState reports whether a request is pending and how long remains in its receive inactivity budget.
func (l *Lane) pingState(now time.Time) (bool, time.Duration) {
	// Data and probe batches already record their parse time for delivery feedback.
	l.progress.mu.Lock()
	parsedAt := l.progress.parsedAt
	l.progress.mu.Unlock()

	l.pingMu.Lock()
	defer l.pingMu.Unlock()
	if l.pendingPingID == 0 {
		return false, 0
	}
	if l.pendingPingAt.IsZero() {
		return true, l.pingInterval
	}
	since := l.pendingPingAt
	if parsedAt.After(since) {
		since = parsedAt
	}
	if l.lastControlAt.After(since) {
		since = l.lastControlAt
	}
	return true, l.pingTimeout - now.Sub(since)
}

// recordControlReceive extends a pending Ping's inactivity budget on valid control traffic.
func (l *Lane) recordControlReceive() {
	l.pingMu.Lock()
	l.lastControlAt = time.Now()
	l.pingMu.Unlock()
}

// startPing records a timing request before exposing it to the carrier writer.
func (l *Lane) startPing(identifier uint64) {
	l.pingMu.Lock()
	l.pendingPingID = identifier
	l.pendingPingAt = time.Time{}
	l.pendingPingMicros = 0
	l.pendingPingBuilt = false
	l.pingMu.Unlock()
}

// recordPingSend binds the request to its writer-sampled timestamp before carrier exposure.
func (l *Lane) recordPingSend(identifier, sendMicros uint64) {
	l.pingMu.Lock()
	if l.pendingPingID == identifier {
		l.pendingPingMicros = sendMicros
		l.pendingPingBuilt = true
		l.exposedPingID.Store(identifier)
	}
	l.pingMu.Unlock()
}

// recordPingWritten starts the inactivity timeout after the carrier accepts the complete request.
func (l *Lane) recordPingWritten(identifier uint64, now time.Time) {
	l.pingMu.Lock()
	written := l.pendingPingID == identifier
	if written {
		l.pendingPingAt = now
	}
	l.pingMu.Unlock()
	if written {
		l.signalPingChanged()
	}
}

// cancelPing removes only the matching pending request.
func (l *Lane) cancelPing(identifier uint64) {
	l.pingMu.Lock()
	if l.pendingPingID == identifier {
		l.pendingPingID = 0
		l.pendingPingAt = time.Time{}
		l.pendingPingMicros = 0
		l.pendingPingBuilt = false
	}
	l.pingMu.Unlock()
}

// completePing returns the local send timestamp only for a matching request built by the carrier writer.
func (l *Lane) completePing(identifier uint64) (uint64, bool) {
	l.pingMu.Lock()
	if !l.pendingPingBuilt || l.pendingPingID != identifier {
		l.pingMu.Unlock()
		return 0, false
	}
	sendMicros := l.pendingPingMicros
	l.pendingPingID = 0
	l.pendingPingAt = time.Time{}
	l.pendingPingMicros = 0
	l.pendingPingBuilt = false
	l.pingMu.Unlock()
	l.signalPingChanged()
	return sendMicros, true
}

// signalPingChanged wakes the ping state machine after timing-state or real-data progress.
func (l *Lane) signalPingChanged() {
	select {
	case l.pingChanged <- struct{}{}:
	default:
	}
}

// nextIdleInterval doubles current without exceeding maximum.
func nextIdleInterval(current, maximum time.Duration) time.Duration {
	if current >= maximum/2 {
		return maximum
	}
	return current * 2
}

// lanePhase returns a stable sub-interval offset that spreads simultaneous lane startup work.
func lanePhase(laneID protocol.LaneID, generation uint64, spread time.Duration) time.Duration {
	if spread <= 0 {
		return 0
	}
	hash := uint64(14695981039346656037)
	for _, value := range [2]uint64{uint64(laneID), generation} {
		for range 8 {
			hash ^= value & 0xff
			hash *= 1099511628211
			value >>= 8
		}
	}
	return time.Duration(hash % uint64(spread))
}

// write serializes initial, control, and data frames onto the carrier.
func (l *Lane) write(ctx context.Context) error {
	carrierContext := context.WithoutCancel(ctx)
	if l.controlBatch[0].Type == protocol.FrameClockSync {
		if err := l.writeFrames(carrierContext, l.controlBatch[:1]); err != nil {
			return err
		}
		l.controlBatch[0] = protocol.Frame{}
	}
	controlFrames := 0
	for {
		if served, err := l.writeDataAfterControlBurst(carrierContext, &controlFrames); err != nil {
			return err
		} else if served {
			continue
		}
		request, ready := l.nextControl(controlFrames == 0)
		if !ready {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case request = <-l.pong:
			case request = <-l.control:
			case <-l.store.Ready():
				if err := l.writeReadyData(carrierContext); err != nil {
					return err
				}
				controlFrames = 0
				continue
			case <-l.store.Done():
				return ErrLaneAbandoned
			}
		}
		count, terminal, err := l.writeControlBatch(carrierContext, request, maximumConsecutiveControlFrames-controlFrames)
		if err != nil || terminal {
			return err
		}
		controlFrames += count
	}
}

// writeDataAfterControlBurst offers ready Data one turn after the shared control allowance is exhausted. A paused or
// empty store does not block controls or reopen the timing gate.
func (l *Lane) writeDataAfterControlBurst(ctx context.Context, controlFrames *int) (bool, error) {
	if *controlFrames != maximumConsecutiveControlFrames {
		return false, nil
	}
	select {
	case <-l.store.Ready():
		if err := l.writeReadyData(ctx); err != nil {
			return false, err
		}
		*controlFrames = 0
		return true, nil
	default:
		*controlFrames = 0
		return false, nil
	}
}

// nextControl prefers a timing response at a burst's start and ordinary controls within the remaining budget.
func (l *Lane) nextControl(preferPong bool) (controlWrite, bool) {
	first, second := l.control, l.pong
	if preferPong {
		first, second = second, first
	}
	select {
	case request := <-first:
		return request, true
	default:
	}
	select {
	case request := <-second:
		return request, true
	default:
		return controlWrite{}, false
	}
}

// writeReadyData writes one notified data batch and normalizes store lifecycle results.
func (l *Lane) writeReadyData(ctx context.Context) error {
	err := l.writeDataBatch(ctx)
	if errors.Is(err, packetqueue.ErrClosed) {
		return ErrLaneAbandoned
	}
	if errors.Is(err, packetqueue.ErrEmpty) {
		return nil
	}
	return err
}

// writeDataBatch coalesces only data already available without introducing a batching delay.
func (l *Lane) writeDataBatch(ctx context.Context) error {
	target := max(uint64(1024), l.store.writeBudget.Load())
	recordBytes := l.dataRecordBytes
	// Preserve rate-limited batches until the writer reaches its maximum coalescing budget.
	if target < targetDataBatchBytes {
		recordBytes = 0
	}
	count, err := l.store.takeBatch(l.dataBatch[:], l.dataOwnership[:], int(target), recordBytes)
	if err != nil {
		return err
	}
	err = l.writeDataFrames(ctx, l.dataBatch[:count])
	clear(l.dataBatch[:count])
	for index := range count {
		l.dataOwnership[index].Release()
	}
	return err
}

// writeControlBatch collects lane progress reports up to the fairness limit. Any other control ends the batch.
// Success callbacks run in queue order after the complete carrier write succeeds. The second result tells the writer
// to stop before dequeuing any more work, even if the shutdown callback has not yet canceled the lane.
func (l *Lane) writeControlBatch(ctx context.Context, first controlWrite, limit int) (int, bool, error) {
	frames := l.controlBatch[:]
	defer clear(frames)
	var callbacks [maximumConsecutiveControlFrames]func()
	count := 0
	request := first
	for {
		frame, err := request.build(l.clock.NowMicros())
		if err != nil {
			return count, false, err
		}
		if frame.Type == 0 {
			break
		}
		frames[count] = frame
		callbacks[count] = request.sent
		count++
		if frame.Type != protocol.FrameLaneProgress || count == limit {
			break
		}
		var ready bool
		request, ready = l.nextControl(false)
		if !ready {
			break
		}
	}
	if count == 0 {
		return 0, false, nil
	}
	if err := l.writeFrames(ctx, frames[:count]); err != nil {
		return count, false, err
	}
	for _, callback := range callbacks[:count] {
		if callback != nil {
			callback()
		}
	}
	last := frames[count-1].Type
	return count, last == protocol.FrameCloseSession || last == protocol.FrameError, nil
}

// writeFrames writes one control batch within the carrier stall budget.
func (l *Lane) writeFrames(ctx context.Context, frames []protocol.Frame) error {
	return carrier.WriteFramesWithin(ctx, l.carrier, frames, l.writeTimeout)
}

// writeDataFrames writes one data batch within the carrier stall budget.
func (l *Lane) writeDataFrames(ctx context.Context, data []protocol.Data) error {
	if err := carrier.WriteDataBatchWithin(ctx, l.carrier, data, l.writeTimeout); err != nil {
		return err
	}
	// Only the carrier writer sets this flag. The ping worker consumes it once per request.
	if !l.activeData.Load() {
		l.activeData.Store(true)
		l.signalPingChanged()
	}
	return nil
}

// SendControl queues one fixed control frame and invokes onSent after carrier write completion.
func (l *Lane) SendControl(frame protocol.Frame, onSent func()) bool {
	if !frame.Type.Valid() || frame.Type == protocol.FrameData {
		return false
	}
	request := controlWrite{build: func(uint64) (protocol.Frame, error) { return frame, nil }, sent: onSent}
	select {
	case l.control <- request:
		return true
	default:
		return false
	}
}

// ValidatePingProgress bounds parsing feedback by timing requests exposed to this generation's carrier writer.
func (l *Lane) ValidatePingProgress(identifier uint64) bool {
	return identifier <= l.exposedPingID.Load()
}

// read parses incoming frames and delivers accepted data to the UDP endpoint.
func (l *Lane) read(ctx context.Context) error {
	carrierContext := context.WithoutCancel(ctx)
	clockSyncPending := l.clockSyncTimeout > 0
	readContext := carrierContext
	var cancelSync context.CancelFunc
	if clockSyncPending {
		// Run owns teardown on lane cancellation. Only this phase deadline may cancel the carrier read directly.
		readContext, cancelSync = context.WithTimeout(carrierContext, l.clockSyncTimeout)
		defer cancelSync()
	}
	var frames [datagram.MaximumBatchSize]protocol.Frame
	for {
		count, err := carrier.ReadFrames(readContext, l.carrier, frames[:])
		if err != nil && count == 0 {
			return err
		}
		for index := 0; index < count; {
			frame := frames[index]
			if clockSyncPending && frame.Type != protocol.FrameClockSync {
				return ErrClockSyncRequired
			}
			if frame.Type == protocol.FrameData {
				end := index + 1
				for end < count && frames[end].Type == protocol.FrameData {
					end++
				}
				if err := l.readDataBatch(ctx, frames[index:end]); err != nil {
					return err
				}
				index = end
				continue
			}
			if err := l.readControl(ctx, frame, &clockSyncPending); err != nil {
				return err
			}
			l.recordControlReceive()
			if readContext != carrierContext && !clockSyncPending {
				cancelSync()
				readContext = carrierContext
				if l.clockSynced != nil {
					l.clockSynced()
				}
			}
			index++
		}
		clear(frames[:count])
		if err != nil {
			return err
		}
	}
}

// readDataBatch validates, acknowledges, and delivers one consecutive data-frame vector.
func (l *Lane) readDataBatch(ctx context.Context, frames []protocol.Frame) error {
	var data [datagram.MaximumBatchSize]protocol.Data
	var frameBytes uint64
	count := 0
	for _, frame := range frames {
		packet, err := protocol.ConsumeData(frame)
		if err != nil {
			return err
		}
		frameBytes += uint64(protocol.FrameSize(len(frame.Payload)))
		if packet.PacketID == 0 {
			continue
		}
		if !wgpacket.Classify(packet.Payload).Accepted() {
			return ErrInvalidWireGuardPacket
		}
		data[count] = packet
		count++
	}
	if count > 0 {
		if err := l.receiver.ValidateDeadlines(data[:count]); err != nil {
			return err
		}
	}
	if err := l.progress.addData(uint64(len(frames)), frameBytes); err != nil {
		return err
	}
	return l.receiver.deliverBatch(ctx, data[:count])
}

// readControl processes one non-data frame and updates clock-sync admission state.
func (l *Lane) readControl(ctx context.Context, frame protocol.Frame, clockSyncPending *bool) error {
	switch frame.Type {
	case protocol.FrameClockSync:
		if !*clockSyncPending {
			return ErrUnexpectedFrame
		}
		if err := l.readClockSync(frame); err != nil {
			return err
		}
		*clockSyncPending = false
		return nil
	case protocol.FrameLaneProgress:
		report, err := protocol.ParseLaneProgress(frame)
		if err != nil {
			return err
		}
		if l.reportResult == nil {
			l.reportResult = make(chan error, 1)
		}
		return l.observer.ObserveLaneProgress(ctx, protocol.LaneGeneration{
			LaneID:     l.laneID,
			Generation: l.generation,
		}, report, l.clock.NowMicros(), l.reportResult)
	case protocol.FramePing:
		return l.readPing(frame)
	case protocol.FramePong:
		pong, err := protocol.ParseTimingPong(frame)
		if err != nil {
			return err
		}
		receiveMicros := l.clock.NowMicros()
		sendMicros, matched := l.completePing(pong.ID)
		if !matched {
			return ErrUnexpectedPong
		}
		sample := clockmap.Sample{
			LocalSendMicros:     sendMicros,
			RemoteReceiveMicros: pong.ReceiveMicros,
			RemoteSendMicros:    pong.SendMicros,
			LocalReceiveMicros:  receiveMicros,
		}
		mapping, err := clockmap.Estimate(sample)
		if err != nil {
			return err
		}
		if ClockMappingUsable(mapping) {
			l.receiver.UpdateClock(mapping.Inverse())
			l.observeTiming(sample)
		}
		return nil
	case protocol.FrameRTTCalibration:
		value, err := protocol.ParseRTTCalibration(frame)
		if err != nil {
			return err
		}
		return l.observer.ObserveRTTCalibration(protocol.LaneGeneration{
			LaneID:     l.laneID,
			Generation: l.generation,
		}, value, l.clock.NowMicros())
	case protocol.FrameAbandonLane:
		generation, err := protocol.ParseAbandonLane(frame)
		if err != nil {
			return err
		}
		return l.observer.ObserveAbandonLane(ctx, generation)
	case protocol.FrameCloseSession:
		if l.closeSession == nil {
			return ErrUnexpectedFrame
		}
		return ErrRemoteClosed
	case protocol.FrameError:
		value, err := protocol.ParseErrorFrame(frame)
		if err != nil {
			return err
		}
		return (*RemoteError)(&value)
	default:
		return fmt.Errorf("%w: type %d", ErrUnexpectedFrame, frame.Type)
	}
}

// readClockSync completes the client's sample with this generation's admission timestamps.
func (l *Lane) readClockSync(frame protocol.Frame) error {
	syncFrame, err := protocol.ParseClockSync(frame)
	if err != nil {
		return err
	}
	sample := clockmap.Sample{
		LocalSendMicros:     syncFrame.ClientSendMicros,
		RemoteReceiveMicros: l.admissionTiming.ReceiveMicros,
		RemoteSendMicros:    l.admissionTiming.SendMicros,
		LocalReceiveMicros:  syncFrame.ClientReceiveMicros,
	}
	mapping, err := clockmap.Estimate(sample)
	if err != nil {
		return err
	}
	if !ClockMappingUsable(mapping) {
		return ErrStaleClockSample
	}
	l.receiver.UpdateClock(mapping)
	l.observeTiming(sample)
	return nil
}

// readPing reserves one timing response independently of ordinary control queue pressure.
func (l *Lane) readPing(frame protocol.Frame) error {
	ping, err := protocol.ParseTimingPing(frame)
	if err != nil {
		return err
	}
	receiveMicros := l.clock.NowMicros()
	if len(l.pong) != 0 {
		return protocol.ErrInvalidControlFrame
	}
	if err := l.progress.addPing(ping.ID); err != nil {
		return err
	}
	request := controlWrite{build: func(sendMicros uint64) (protocol.Frame, error) {
		return protocol.MarshalTimingPong(protocol.TimingPong{
			ID:            ping.ID,
			ReceiveMicros: receiveMicros,
			SendMicros:    sendMicros,
		})
	}}
	// The sole reader owns admission, and the writer can only free this reserved slot.
	l.pong <- request
	return nil
}

// report arms feedback deadlines only while unreported progress exists.
func (l *Lane) report(ctx context.Context) error {
	timer := time.NewTimer(l.reportInterval)
	timer.Stop()
	defer timer.Stop()
	var due time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			due = time.Time{}
		case <-l.progress.notify:
		}
		snapshot, next := l.progress.claim(l.laneID, l.generation, time.Now(), l.effectiveReportInterval())
		if snapshot.revision != 0 {
			complete := func(sent bool) { l.progress.complete(snapshot, sent) }
			if !l.observer.RouteLaneProgress(snapshot.report, snapshot.parsedAt, complete) {
				complete(false)
			}
		}
		if next == due {
			continue
		}
		due = next
		if due.IsZero() {
			timer.Stop()
		} else {
			timer.Reset(time.Until(due))
		}
	}
}

// addData atomically records one validated batch of consecutive data frames in carrier order.
func (p *deliveryProgress) addData(frames, bytes uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if bytes > ^uint64(0)-p.dataBytes || frames > ^uint64(0)-p.dataFrames || p.revision == ^uint64(0) {
		return ErrCounterExhausted
	}
	p.noteParseLocked()
	p.dataBytes += bytes
	p.dataFrames += frames
	p.revision++
	p.notifyProgressLocked()
	return nil
}

// addPing requires the next consecutive Ping ID and requests immediate feedback.
func (p *deliveryProgress) addPing(identifier uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if identifier == 0 || identifier != p.pingID+1 {
		return protocol.ErrInvalidControlFrame
	}
	if p.revision == ^uint64(0) {
		return ErrCounterExhausted
	}
	p.noteParseLocked()
	p.pingID = identifier
	p.eager = true
	p.revision++
	if p.pendingRevision == 0 {
		p.signal()
	}
	return nil
}

// claim snapshots due feedback and returns the next reporting or retry deadline under the same lock. A zero revision
// means nothing is due now. A zero deadline stops the timer until new progress arrives.
func (p *deliveryProgress) claim(laneID protocol.LaneID, generation uint64, now time.Time,
	interval time.Duration) (reportSnapshot, time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.revision == p.reported {
		return reportSnapshot{}, time.Time{}
	}
	if p.pendingRevision != 0 {
		if retry := p.pendingAt.Add(4 * interval); now.Before(retry) {
			return reportSnapshot{}, retry
		}
	} else if !p.eager && p.reportedDataFrames != 0 && !p.thresholdReachedLocked() {
		if due := p.firstChangedAt.Add(interval); now.Before(due) {
			return reportSnapshot{}, due
		}
	}
	snapshot := reportSnapshot{
		report: protocol.LaneProgress{
			LaneID:     laneID,
			Generation: generation,
			DataFrames: p.dataFrames,
			PingID:     p.pingID,
		},
		revision:  p.revision,
		dataBytes: p.dataBytes,
		parsedAt:  p.parsedAt,
	}
	p.pendingRevision = p.revision
	p.pendingAt = now
	p.eager = false
	return snapshot, now.Add(4 * interval)
}

// complete records whether one claimed report completed a carrier write.
func (p *deliveryProgress) complete(snapshot reportSnapshot, sent bool) {
	p.mu.Lock()
	if sent && snapshot.revision > p.reported {
		p.reported = snapshot.revision
		p.reportedDataBytes = snapshot.dataBytes
		p.reportedDataFrames = snapshot.report.DataFrames
	}
	if sent && p.pendingRevision == snapshot.revision {
		p.pendingRevision = 0
		p.pendingAt = time.Time{}
	}
	p.mu.Unlock()
	p.signal()
}

// notifyProgressLocked signals the first unreported change and either immediate-feedback data threshold.
func (p *deliveryProgress) notifyProgressLocked() {
	if p.pendingRevision == 0 && (p.revision-p.reported == 1 || p.thresholdReachedLocked()) {
		p.signal()
	}
}

// thresholdReachedLocked reports whether unreported data warrants feedback before the maximum delay.
func (p *deliveryProgress) thresholdReachedLocked() bool {
	return p.dataFrames-p.reportedDataFrames >= reportFrameThreshold ||
		p.dataBytes-p.reportedDataBytes >= reportByteThreshold
}

// signal publishes coalesced changed-progress notification without blocking a carrier reader.
func (p *deliveryProgress) signal() {
	select {
	case p.notify <- struct{}{}:
	default:
	}
}

// reportSnapshot preserves exact progress ownership across delayed and duplicated report writes.
type reportSnapshot struct {
	report    protocol.LaneProgress
	revision  uint64
	dataBytes uint64
	parsedAt  time.Time
}

// noteParseLocked starts a new reporting interval at the first parse beyond the
// claimed prefix, even if its carrier write has not finished yet.
func (p *deliveryProgress) noteParseLocked() {
	now := time.Now()
	if p.revision == p.reported || p.revision == p.pendingRevision {
		p.firstChangedAt = now
		p.eager = p.parsedAt.IsZero() || now.Sub(p.parsedAt) >= defaultReportInterval
	}
	p.parsedAt = now
}

// observeTiming applies lane timing and shortens feedback delay on low-latency paths.
func (l *Lane) observeTiming(sample clockmap.Sample) {
	roundTrip := adjustedRTTMicros(sample)
	if roundTrip == 0 {
		return
	}
	l.reportRTTMicros.Store(roundTrip)
	l.progress.signal()
	l.observer.ObserveTiming(l.laneID, l.generation, sample)
}

// effectiveReportInterval bounds feedback delay by both the configured maximum and measured RTT.
func (l *Lane) effectiveReportInterval() time.Duration {
	if rtt := l.reportRTTMicros.Load(); rtt != 0 {
		return min(l.reportInterval, max(time.Millisecond, time.Duration(rtt/4)*time.Microsecond))
	}
	return l.reportInterval
}

// SendLaneProgress samples report waiting time immediately before the carrier writer builds its frame.
func (l *Lane) SendLaneProgress(report protocol.LaneProgress, parsedAt time.Time, onSent func()) bool {
	request := controlWrite{
		build: func(uint64) (protocol.Frame, error) {
			report.DelayMicros = uint64(max(0, time.Since(parsedAt)/time.Microsecond))
			return protocol.MarshalLaneProgress(report)
		},
		sent: onSent,
	}
	select {
	case l.control <- request:
		return true
	default:
		return false
	}
}

// SendRTTCalibration queues a hint or transaction phase without blocking the carrier writer during drain preparation.
func (l *Lane) SendRTTCalibration(request RTTCalibrationWrite) bool {
	select {
	case l.control <- controlWrite{
		build: func(sendMicros uint64) (protocol.Frame, error) {
			value, valid := request.Build(sendMicros)
			if !valid {
				return protocol.Frame{}, nil
			}
			return protocol.MarshalRTTCalibration(value)
		},
		sent: request.Sent,
	}:
		return true
	default:
		return false
	}
}
