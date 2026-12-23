package relay

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
)

func TestMeasurementCoordinatorRejectBegin(t *testing.T) {
	for _, tt := range []struct {
		name      string
		busy      bool
		queueFull bool
	}{
		{name: "Busy", busy: true},
		{name: "Cooldown"},
		{name: "FullSchedulerQueue", queueFull: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := newMeasurementFixture(t, true, 2)
				server := newMeasurementFixture(t, false, 2)
				switch {
				case tt.busy:
					server.receive(t, server.target, protocol.RTTCalibration{Kind: protocol.RTTCalibrationBegin, ID: 1}, 1)
					server.apply(t)
					server.write(t, 1)
				case tt.queueFull:
					for range cap(server.scheduler.events) {
						server.scheduler.events <- schedulerEvent{}
					}
				default:
					server.scheduler.measurements.nextAt = time.Now().Add(time.Millisecond)
				}
				active := server.scheduler.measurements.active
				deadline := server.scheduler.measurementDeadline
				client.scheduler.measurements.nextID = 1
				client.preferred = 2
				client.scheduler.measurements.request(client.target)
				client.apply(t)
				for index := range 2 {
					begin := client.write(t, 10)
					begin.deliver(t, server, 20)
					begin.deliver(t, server, 20)
					server.apply(t)
					if len(server.writes) != 1 {
						t.Fatalf("got %d responses to Begin on lane %d, want one", len(server.writes), begin.source.LaneID)
					}
					rejected := server.write(t, 30)
					if rejected.source != begin.source || rejected.value.Kind != protocol.RTTCalibrationReady ||
						rejected.value.Accepted || rejected.value.ID != begin.value.ID {
						t.Fatal("negative Ready did not match its carrier and operation")
					}
					rejected.deliver(t, client, 40)
					client.apply(t)
					if client.paused() != (index == 0) {
						t.Fatal("client must resume as soon as every target has been declined")
					}
					// The other Begin can arrive after the cooldown ends.
					time.Sleep(time.Millisecond)
				}
				if server.scheduler.measurements.active != active || server.scheduler.measurementDeadline != deadline ||
					server.paused() != tt.busy {
					t.Fatal("declined operation changed the server's pause")
				}
				if len(client.cancels) != 0 {
					t.Fatal("a fully declined operation sent Cancel")
				}
			})
		})
	}
}

func TestMeasurementCoordinatorReadyQueueFullAfterExposure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := newMeasurementFixture(t, false, 2)
		begin := protocol.RTTCalibration{Kind: protocol.RTTCalibrationBegin, ID: 1}
		server.receive(t, server.target, begin, 1)
		server.apply(t)
		if ready := server.write(t, 2); !ready.value.Accepted {
			t.Fatal("missing initial positive Ready")
		}
		// Another target's Begin can arrive after the first writer has committed the operation.
		other := server.lanes[2].registration
		refused := 0
		other.SendRTTCalibration = func(RTTCalibrationWrite) bool {
			refused++
			return false
		}
		server.scheduler.measurements.register(other)
		server.receive(t, protocol.LaneGeneration{LaneID: 2, Generation: 1}, begin, 3)
		server.apply(t)
		if refused != 1 {
			t.Fatalf("refused Ready count = %d, want 1", refused)
		}
		if !server.paused() || len(server.cancels) != 0 {
			t.Fatal("a late queue refusal retracted the first Ready")
		}
		server.receive(t, server.target, protocol.RTTCalibration{Kind: protocol.RTTCalibrationCancel, ID: 1}, 4)
		server.apply(t)
		if server.paused() || len(server.cancels) != 0 {
			t.Fatal("client withdrawal retained preparation or caused an echo")
		}
	})
}

func TestMeasurementCoordinatorReplyQueueFull(t *testing.T) {
	for _, tt := range []struct {
		name      string
		targets   int
		failed    protocol.LaneID
		goodFirst bool
	}{
		{name: "OnlyTarget", targets: 1, failed: 1},
		{name: "RejectedRootFirst", targets: 2, failed: 1},
		{name: "RejectedSecondaryFirst", targets: 2, failed: 2},
		{name: "ExposedReplyBeforeRejectedRoot", targets: 2, failed: 1, goodFirst: true},
		{name: "ExposedReplyBeforeRejectedSecondary", targets: 2, failed: 2, goodFirst: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := newMeasurementFixture(t, true, tt.targets)
				server := newMeasurementFixture(t, false, tt.targets)
				for index := range tt.targets {
					client.scheduler.measurements.request(protocol.LaneGeneration{LaneID: protocol.LaneID(index + 1), Generation: 1})
				}
				client.apply(t)
				for range tt.targets {
					client.write(t, 1).deliver(t, server, 1)
					server.apply(t)
				}
				for range tt.targets {
					server.write(t, 1).deliver(t, client, 1)
				}
				probes := make(map[protocol.LaneID]measurementTransmission)
				for range tt.targets {
					probe := client.write(t, 100)
					probes[probe.source.LaneID] = probe
				}
				attempt := server.scheduler.measurements.attempts[tt.failed]
				deadline := server.scheduler.measurementDeadline
				peer := server.scheduler.measurements.peers[tt.failed]
				refused := 0
				peer.SendRTTCalibration = func(RTTCalibrationWrite) bool {
					refused++
					return false
				}
				server.scheduler.measurements.register(peer)
				var good protocol.LaneID
				var reply measurementTransmission
				for id, probe := range probes {
					if id == tt.failed {
						continue
					}
					good = id
					if tt.goodFirst {
						probe.deliver(t, server, 200)
						reply = server.write(t, 200)
					}
				}
				probes[tt.failed].deliver(t, server, 200)
				if refused != 1 || !attempt.finished {
					t.Fatal("an unqueued Reply retained a target with no exposed hold promise")
				}
				server.apply(t)
				if tt.targets > 1 {
					if !server.paused() || server.scheduler.measurementDeadline != deadline {
						t.Fatal("refusing one Reply released or extended another target's quiet promise")
					}
					if !tt.goodFirst {
						probes[good].deliver(t, server, 200)
						reply = server.write(t, 200)
					}
					reply.deliver(t, client, 300)
					client.apply(t)
					result := client.write(t, 400)
					if !result.value.Valid {
						t.Fatal("refusing another target's Reply rejected valid independent timing")
					}
					result.sent()
					client.apply(t)
					result.deliver(t, server, 500)
					server.apply(t)
					if server.lanes[good].minimumRTTMicros != 200 {
						t.Fatal("the remaining target did not apply its actual measured RTT")
					}
				}
				if server.paused() || server.scheduler.measurements.active != nil ||
					server.scheduler.pendingMeasurementDrain.Load() || server.scheduler.input.pauseOwner != nil {
					t.Fatal("completed or unqueued replies retained session pause ownership")
				}
				if server.lanes[tt.failed].minimumRTTMicros != 10_000 || !client.paused() {
					t.Fatal("an unqueued server Reply applied timing or retracted the client's independent Probe promise")
				}
				time.Sleep(time.Until(client.scheduler.measurementDeadline))
				client.apply(t)
				if client.paused() {
					t.Fatal("the missing Reply extended the client's fixed pause")
				}
			})
		})
	}
}

func TestMeasurementCoordinatorResultQueueFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newMeasurementFixture(t, true, 1)
		server := newMeasurementFixture(t, false, 1)
		prepareMeasurement(t, client, server)
		client.write(t, 100).deliver(t, server, 200)
		reply := server.write(t, 200)
		for range cap(client.writes) {
			client.writes <- measurementQueued{}
		}
		reply.deliver(t, client, 300)
		client.apply(t)
		attempt := client.scheduler.measurements.active
		deadline := client.scheduler.measurementDeadline
		if attempt == nil || attempt.finished || attempt.stage != protocol.RTTCalibrationReply || !client.paused() ||
			client.lanes[1].minimumRTTMicros != 200 {
			t.Fatal("an unqueued Result retracted the exposed Probe promise or lost validated local timing")
		}
		time.Sleep(time.Until(deadline) - time.Nanosecond)
		client.apply(t)
		if !client.paused() || client.scheduler.measurementDeadline != deadline {
			t.Fatal("Result queue refusal released or extended the independent Probe promise")
		}
		time.Sleep(time.Nanosecond)
		client.apply(t)
		if client.paused() || client.scheduler.measurements.active != nil || client.scheduler.pendingMeasurementDrain.Load() {
			t.Fatal("an unqueued Result extended the client's fixed pause")
		}
	})
}

func TestMeasurementCoordinatorUnexposedQueueFull(t *testing.T) {
	for _, tt := range []struct {
		name      string
		phase     protocol.RTTCalibrationKind
		targets   int
		failed    protocol.LaneID
		earlyRoot bool
	}{
		{name: "BeginOnlyTarget", phase: protocol.RTTCalibrationBegin, targets: 1, failed: 1},
		{name: "BeginSecondaryTarget", phase: protocol.RTTCalibrationBegin, targets: 2, failed: 2},
		{name: "ReadyOnlyTarget", phase: protocol.RTTCalibrationReady, targets: 1, failed: 1},
		{name: "ReadyRootTarget", phase: protocol.RTTCalibrationReady, targets: 2, failed: 1},
		{name: "ReadyRootBeforeSiblingEnrollment", phase: protocol.RTTCalibrationReady, targets: 2, failed: 1, earlyRoot: true},
		{name: "ReadySecondaryTarget", phase: protocol.RTTCalibrationReady, targets: 2, failed: 2},
		{name: "ProbeOnlyTarget", phase: protocol.RTTCalibrationProbe, targets: 1, failed: 1},
		{name: "ProbeRootTarget", phase: protocol.RTTCalibrationProbe, targets: 2, failed: 1},
		{name: "ProbeSecondaryTarget", phase: protocol.RTTCalibrationProbe, targets: 2, failed: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := newMeasurementFixture(t, true, tt.targets)
				server := newMeasurementFixture(t, false, tt.targets)
				rejecting := client
				if tt.phase == protocol.RTTCalibrationReady {
					rejecting = server
					// The failed writer uses the same full queue for fixed control frames.
					server.lanes[tt.failed].registration.SendControl = func(protocol.Frame, func()) bool { return false }
				}
				peer := rejecting.lanes[tt.failed].registration
				queue := peer.SendRTTCalibration
				blocked := tt.phase != protocol.RTTCalibrationProbe
				refused := 0
				peer.SendRTTCalibration = func(request RTTCalibrationWrite) bool {
					if blocked {
						refused++
						return false
					}
					return queue(request)
				}
				rejecting.scheduler.measurements.register(peer)
				for index := range tt.targets {
					client.scheduler.measurements.request(protocol.LaneGeneration{LaneID: protocol.LaneID(index + 1), Generation: 1})
				}
				client.apply(t)
				clientDeadline := client.scheduler.measurementDeadline
				if tt.phase == protocol.RTTCalibrationBegin {
					blocked = false
				}
				for len(client.writes) > 0 {
					begin := client.write(t, 1)
					if begin.value.Kind != protocol.RTTCalibrationBegin {
						t.Fatal("preparation queued timing before server readiness")
					}
					begin.deliver(t, server, 1)
					if tt.earlyRoot {
						server.apply(t)
					}
				}
				server.apply(t)
				serverDeadline := server.scheduler.measurementDeadline
				if tt.phase == protocol.RTTCalibrationProbe {
					blocked = true
				}
				if tt.phase == protocol.RTTCalibrationReady && tt.targets > 1 {
					if len(server.cancels) != 1 || server.cancels[0].source.LaneID == tt.failed || server.paused() {
						t.Fatal("missing withdrawal on the available lane after refusing a required Ready")
					}
					server.cancels[0].deliver(t, client, 1)
				} else if len(server.cancels) != 0 {
					t.Fatal("unexpected server Cancel")
				}
				for len(server.writes) > 0 {
					if tt.phase == protocol.RTTCalibrationReady {
						if _, ok := (<-server.writes).request.Build(1); ok {
							t.Fatal("queued Ready survived withdrawal")
						}
						continue
					}
					ready := server.write(t, 1)
					if ready.value.Kind != protocol.RTTCalibrationReady {
						t.Fatal("the server queued a reply before receiving a probe")
					}
					ready.deliver(t, client, 1)
				}
				blocked = false
				client.apply(t)
				server.apply(t)
				if refused != 1 {
					t.Fatalf("refused phase count = %d, want 1", refused)
				}
				completed := 0
				for len(client.writes) > 0 {
					probe := client.write(t, 100)
					if probe.value.Kind != protocol.RTTCalibrationProbe || probe.source.LaneID == tt.failed {
						t.Fatal("an unqueued or unprepared target acquired a timed probe")
					}
					probe.deliver(t, server, 200)
					server.write(t, 200).deliver(t, client, 300)
					client.apply(t)
					result := client.write(t, 400)
					if !result.value.Valid || result.source != probe.source {
						t.Fatal("queue refusal lost an independent carrier's valid timing")
					}
					result.sent()
					client.apply(t)
					result.deliver(t, server, 500)
					server.apply(t)
					completed++
				}
				wantCompleted := 0
				if tt.targets > 1 && tt.phase != protocol.RTTCalibrationReady {
					wantCompleted = 1
				}
				if completed != wantCompleted {
					t.Fatalf("completed measurements = %d, want %d", completed, wantCompleted)
				}
				assertState := func(endpoint *measurementFixture, paused bool) {
					t.Helper()
					if (endpoint.scheduler.measurements.active != nil) != paused ||
						endpoint.scheduler.pendingMeasurementDrain.Load() != paused ||
						(endpoint.scheduler.input.pauseOwner != nil) != paused {
						t.Fatal("queue refusal left inconsistent session ownership")
					}
					for _, lane := range endpoint.lanes {
						store := lane.registration.Store
						if store.measurementDrain.Load() != paused || store.measurementSupplyPaused != paused {
							t.Fatal("queue refusal retained an unexposed pause or retracted another target's promise")
						}
						want := uint64(10_000)
						if wantCompleted > 0 && lane.registration.LaneID != tt.failed {
							want = 200
						}
						if lane.minimumRTTMicros != want {
							t.Fatal("queue refusal applied missing timing or lost independent evidence")
						}
					}
				}
				clientPaused := tt.phase == protocol.RTTCalibrationReady && tt.targets == 1
				serverPaused := tt.phase == protocol.RTTCalibrationProbe
				assertState(client, clientPaused)
				assertState(server, serverPaused)
				if client.scheduler.measurementDeadline != clientDeadline || server.scheduler.measurementDeadline != serverDeadline {
					t.Fatal("a refused queue phase extended the captured deadline")
				}
				if clientPaused {
					time.Sleep(time.Until(clientDeadline) - time.Nanosecond)
					client.apply(t)
					assertState(client, true)
					time.Sleep(time.Nanosecond)
					client.apply(t)
					assertState(client, false)
				}
				if !time.Now().Before(client.scheduler.measurements.nextAt) {
					t.Fatal("the fixture did not check the client's active cooldown")
				}
				wantCancels := 0
				if clientPaused || tt.phase == protocol.RTTCalibrationProbe && tt.targets == 1 {
					wantCancels = 1
				}
				if len(client.cancels) != wantCancels {
					t.Fatalf("client cancellations = %d, want %d", len(client.cancels), wantCancels)
				}
				client.scheduler.measurements.request(client.target)
				client.apply(t)
				if client.scheduler.measurements.active != nil || len(client.writes) != 0 {
					t.Fatal("queue refusal bypassed the remaining cost governor")
				}
				if tt.phase == protocol.RTTCalibrationProbe {
					pending := server.scheduler.measurements.active
					t.Cleanup(pending.cancel)
					time.Sleep(time.Until(client.scheduler.measurements.nextAt))
					client.scheduler.measurements.request(client.target)
					client.apply(t)
					begin := client.write(t, 1000)
					if begin.value.Kind != protocol.RTTCalibrationBegin || begin.value.ID != 2 {
						t.Fatal("a cooled-down retry did not acquire an independent operation")
					}
					begin.deliver(t, server, 1000)
					server.apply(t)
					declined := server.write(t, 1000)
					if declined.value.Kind != protocol.RTTCalibrationReady || declined.value.Accepted || declined.value.ID != 2 {
						t.Fatal("a busy server did not reject the new operation independently")
					}
					declined.deliver(t, client, 1000)
					client.apply(t)
					assertState(client, false)
					assertState(server, true)
					if server.scheduler.measurements.active.id != 1 || server.scheduler.measurementDeadline != serverDeadline {
						t.Fatal("a later retry replaced or extended the server's existing operation")
					}
					if wantCancels == 1 {
						// A Cancel delayed on another carrier can arrive after the server has declined a newer ID.
						client.cancels[0].deliver(t, server, 1100)
						server.apply(t)
						assertState(server, false)
						serverPaused = false
						if server.scheduler.measurements.lastPeerID != 2 || !server.scheduler.measurements.declined[1] {
							t.Fatal("canceling older preparation lost the newer rejection")
						}
					}
				}
				if serverPaused {
					time.Sleep(time.Until(serverDeadline) - time.Nanosecond)
					server.apply(t)
					assertState(server, true)
					time.Sleep(time.Nanosecond)
					server.apply(t)
					assertState(server, false)
				}
				if len(client.writes) != 0 || len(server.writes) != 0 {
					t.Fatal("a refused phase left an unexpected write queued")
				}
			})
		})
	}
}
