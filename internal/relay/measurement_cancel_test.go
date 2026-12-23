package relay

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
)

func TestMeasurementCoordinatorCancelPreparation(t *testing.T) {
	for _, tt := range []struct {
		name         string
		otherPrimary bool
		beforeBegin  bool
		queueFull    bool
	}{
		{name: "DelayedReady"},
		{name: "DelayedIncludeLane", otherPrimary: true},
		{name: "CancelOvertakesBegin", beforeBegin: true},
		{name: "AllQueuesFull", queueFull: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := newMeasurementFixture(t, true, 2)
				server := newMeasurementFixture(t, false, 2)
				if tt.otherPrimary {
					server.preferred = 2
				}
				// Preparation may be blocked on the original carrier. Cancellation has no such affinity.
				client.lanes[1].registration.SendControl = func(protocol.Frame, func()) bool { return false }
				if tt.queueFull {
					client.lanes[2].registration.SendControl = client.lanes[1].registration.SendControl
				}
				client.scheduler.measurements.request(client.target)
				client.apply(t)
				begin := client.write(t, 0)
				var delayed measurementTransmission
				if !tt.beforeBegin {
					begin.deliver(t, server, 0)
					server.apply(t)
					delayed = server.write(t, 0)
					want := protocol.RTTCalibrationReady
					if tt.otherPrimary {
						want = protocol.RTTCalibrationIncludeLane
					}
					if delayed.value.Kind != want || !server.paused() {
						t.Fatal("server did not prepare the expected response")
					}
				}
				time.Sleep(250 * time.Millisecond)
				client.apply(t)
				if client.paused() || client.scheduler.measurements.active != nil {
					t.Fatal("local preparation waited for Cancel delivery")
				}
				if tt.queueFull {
					if len(client.cancels) != 0 || !server.paused() {
						t.Fatal("queue refusal changed remote ownership")
					}
					time.Sleep(time.Until(server.scheduler.measurementDeadline))
					server.apply(t)
					if server.paused() {
						t.Fatal("server exceeded its own deadline")
					}
					return
				}
				if len(client.cancels) != 1 || client.cancels[0].value.ID != begin.value.ID ||
					client.cancels[0].source.LaneID != 2 {
					t.Fatalf("wrong cancellation or route: %+v", client.cancels)
				}
				cancel := client.cancels[0]
				cancel.deliver(t, server, 250_000)
				cancel.deliver(t, server, 250_000)
				begin.deliver(t, server, 250_000)
				server.apply(t)
				if server.paused() || len(server.writes) != 0 || server.scheduler.measurements.active != nil {
					t.Fatal("a reordered or repeated message acquired or retained the canceled pause")
				}
				if !tt.beforeBegin {
					time.Sleep(50 * time.Millisecond)
					delayed.deliver(t, client, 300_000)
					client.apply(t)
					if client.paused() || len(client.writes) != 0 {
						t.Fatal("late response restarted preparation")
					}
				}
				time.Sleep(13 * time.Second)
				if !tt.beforeBegin {
					delayed.deliver(t, client, 13_300_000)
					client.apply(t)
					if client.paused() || client.scheduler.measurements.nextID != begin.value.ID {
						t.Fatal("stale response started a new operation after cooldown")
					}
				}
				begin.deliver(t, server, 13_300_000)
				server.apply(t)
				if server.paused() || len(server.writes) != 0 {
					t.Fatal("late Begin revived a canceled operation after cooldown")
				}
				client.scheduler.measurements.request(client.target)
				client.apply(t)
				next := client.write(t, 13_300_000)
				next.deliver(t, server, 13_300_000)
				server.apply(t)
				cancel.deliver(t, server, 13_300_000)
				server.apply(t)
				if next.value.ID != begin.value.ID+1 || !server.paused() {
					t.Fatal("old Cancel affected the next operation")
				}
			})
		})
	}
}

func TestMeasurementCoordinatorServerCancel(t *testing.T) {
	for _, tt := range []struct {
		name      string
		lost      protocol.LaneID
		queueFull bool
		crossed   bool
	}{
		{name: "TargetLost", lost: 1},
		{name: "StandbyLost", lost: 2},
		{name: "SurvivingQueueFull", lost: 1, queueFull: true},
		{name: "CrossedCancels", lost: 1, crossed: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := newMeasurementFixture(t, true, 2)
				server := newMeasurementFixture(t, false, 2)
				survivor := server.target
				if tt.lost == survivor.LaneID {
					survivor.LaneID = 2
				}
				if tt.queueFull {
					server.lanes[survivor.LaneID].registration.SendControl = func(protocol.Frame, func()) bool { return false }
				}
				// Hint gives the client the full pause budget. Only the server initially detects the loss.
				server.scheduler.measurements.request(server.target)
				server.write(t, 1).deliver(t, client, 2)
				client.apply(t)
				begin := client.write(t, 3)
				begin.deliver(t, server, 4)
				server.apply(t)
				if !client.paused() || !server.paused() || len(server.writes) != 1 {
					t.Fatal("expected a queued Ready with both endpoints paused")
				}
				time.Sleep(10 * time.Millisecond)
				server.removeLane(t, tt.lost)
				if server.paused() {
					t.Fatal("the server waited for Cancel delivery before reopening Data")
				}
				if _, ok := (<-server.writes).request.Build(6); ok {
					t.Fatal("queued Ready survived proof loss")
				}
				if tt.queueFull {
					if len(server.cancels) != 0 || !client.paused() {
						t.Fatal("unavailable cancellation changed peer ownership")
					}
					time.Sleep(time.Until(client.scheduler.measurementDeadline))
					client.apply(t)
					server.apply(t)
					if client.paused() || server.paused() || len(server.cancels) != 0 {
						t.Fatal("unavailable cancellation extended the pause or caused a late Cancel")
					}
					return
				}
				if len(server.cancels) != 1 || server.cancels[0].source != survivor || server.cancels[0].value.ID != begin.value.ID {
					t.Fatalf("wrong server cancellation or route: %+v", server.cancels)
				}
				wantClientCancels := 0
				if tt.crossed {
					wantClientCancels = 1
					client.removeLane(t, tt.lost)
					if len(client.cancels) != 1 {
						t.Fatal("missing independent client cancellation")
					}
					client.cancels[0].deliver(t, server, 7)
					server.apply(t)
				}
				cancel := server.cancels[0]
				cancel.deliver(t, client, 8)
				client.apply(t)
				if client.paused() || client.scheduler.measurements.active != nil ||
					time.Until(client.scheduler.measurements.nextAt) != measurementRetryInterval {
					t.Fatal("server withdrawal failed to reopen Data or charged more than the actual pause")
				}
				time.Sleep(time.Millisecond)
				cancel.deliver(t, client, 9)
				begin.deliver(t, server, 10)
				client.apply(t)
				server.apply(t)
				if len(client.cancels) != wantClientCancels || len(server.cancels) != 1 ||
					time.Until(client.scheduler.measurements.nextAt) != measurementRetryInterval-time.Millisecond ||
					len(server.writes) != 0 || server.paused() {
					t.Fatal("duplicate cancellation or late Begin caused an echo, new pause, or new cooldown")
				}
			})
		})
	}
}

func TestMeasurementCoordinatorRetiringGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := newMeasurementFixture(t, false, 2)
		// A reader can deliver a final frame after invalidation but before the replacement is published.
		server.scheduler.invalidateLaneState(server.lanes, &server.preferred, server.lanes[1], time.Now())
		server.receive(t, server.target, protocol.RTTCalibration{Kind: protocol.RTTCalibrationCancel, ID: 1}, 1)
		other := protocol.LaneGeneration{LaneID: 2, Generation: 1}
		server.receive(t, other, protocol.RTTCalibration{Kind: protocol.RTTCalibrationBegin, ID: 1}, 2)
		server.apply(t)
		if !server.paused() || len(server.writes) != 1 {
			t.Fatal("a retiring generation suppressed preparation on a current lane")
		}
		if ready := server.write(t, 3); ready.source != other || !ready.value.Accepted {
			t.Fatal("the current lane did not receive a positive Ready")
		}
	})
}

func TestMeasurementCoordinatorRetiredReadyWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := newMeasurementFixture(t, false, 2)
		other := protocol.LaneGeneration{LaneID: 2, Generation: 1}
		begin := protocol.RTTCalibration{Kind: protocol.RTTCalibrationBegin, ID: 1}
		server.receive(t, server.target, begin, 1)
		server.receive(t, other, begin, 2)
		server.apply(t)
		if len(server.writes) != 2 {
			t.Fatal("expected Ready on both targets")
		}
		// Only the second target builds Ready. Its write outcome is unknown when the generation retires.
		first, second := <-server.writes, <-server.writes
		if first.source != server.target {
			first, second = second, first
		}
		if ready, ok := second.request.Build(3); !ok || second.source != other || !ready.Accepted {
			t.Fatal("secondary failed to build a positive Ready")
		}
		server.removeLane(t, other.LaneID)
		if _, ok := first.request.Build(4); ok || !server.paused() || len(server.cancels) != 0 {
			t.Fatal("retiring a Ready writer exposed another Ready or retracted the shared promise")
		}
		time.Sleep(time.Until(server.scheduler.measurementDeadline))
		server.apply(t)
		if server.paused() || len(server.cancels) != 0 {
			t.Fatal("server extended or canceled an exposed promise")
		}
	})
}

func TestMeasurementCoordinatorRetiredTarget(t *testing.T) {
	for _, tt := range []struct {
		name        string
		client      bool
		readyQueued bool
	}{
		{name: "ClientDrainPending", client: true},
		{name: "ServerDrainPending"},
		{name: "ServerReadyQueued", readyQueued: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newMeasurementFixture(t, tt.client, 2)
				other := protocol.LaneGeneration{LaneID: 2, Generation: 1}
				// A removal can precede the drain in the scheduler queue even when both Begins have
				// reached their writers. Neither endpoint has exposed a timing promise yet.
				remove := schedulerEvent{
					kind: schedulerRemove, laneID: other.LaneID, generation: other.Generation, result: make(chan error, 1),
				}
				if !tt.readyQueued {
					f.scheduler.events <- remove
				}
				for _, target := range []protocol.LaneGeneration{f.target, other} {
					if tt.client {
						f.scheduler.measurements.request(target)
						if begin := f.write(t, 1); begin.source != target || begin.value.Kind != protocol.RTTCalibrationBegin {
							t.Fatal("missing Begin before drain admission")
						}
					} else {
						f.receive(t, target, protocol.RTTCalibration{Kind: protocol.RTTCalibrationBegin, ID: 1}, 1)
					}
				}
				if tt.readyQueued {
					f.apply(t)
					if len(f.writes) != 2 {
						t.Fatal("expected one queued Ready per target")
					}
					f.scheduler.events <- remove
				}
				f.apply(t)
				if f.scheduler.pendingMeasurementDrain.Load() || f.scheduler.input.pauseOwner != nil || f.scheduler.measurements.active != nil {
					t.Fatal("a retired target kept preparation alive before exposure")
				}
				for len(f.writes) > 0 {
					if _, ok := (<-f.writes).request.Build(2); ok {
						t.Fatal("a writer exposed Ready after losing the prefix proof")
					}
				}
				if len(f.cancels) != 1 || f.cancels[0].source != f.target || f.cancels[0].value.ID != 1 {
					t.Fatalf("missing cancellation over the surviving lane: %+v", f.cancels)
				}
			})
		})
	}

	for _, tt := range []struct {
		name    string
		exposed bool
	}{
		{name: "QueuedProbe"},
		{name: "AmbiguousProbeWrite", exposed: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := newMeasurementFixture(t, true, 2)
				server := newMeasurementFixture(t, false, 2)
				prepareMeasurement(t, client, server)
				if tt.exposed {
					client.write(t, 100)
				}
				client.removeLane(t, 1)
				if tt.exposed {
					if !client.paused() || len(client.cancels) != 0 {
						t.Fatal("retiring the writer retracted a possibly transmitted Probe")
					}
					time.Sleep(time.Until(client.scheduler.measurementDeadline))
					client.apply(t)
					if client.paused() || len(client.cancels) != 0 {
						t.Fatal("client extended or canceled an exposed promise")
					}
					return
				}
				if client.paused() || len(client.cancels) != 1 || client.cancels[0].source.LaneID != 2 {
					t.Fatal("client did not withdraw revoked preparation on the surviving carrier")
				}
				if _, ok := (<-client.writes).request.Build(200); ok {
					t.Fatal("queued Probe outlived its preparation")
				}
				client.cancels[0].deliver(t, server, 300)
				server.apply(t)
				if server.paused() {
					t.Fatal("server retained the retired generation's preparation")
				}
			})
		})
	}
}

func TestMeasurementCoordinatorCancelBeforeProbeBuild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newMeasurementFixture(t, true, 2)
		server := newMeasurementFixture(t, false, 2)
		prepareMeasurement(t, client, server)
		if len(client.writes) != 1 {
			t.Fatal("missing queued Probe")
		}
		// Exercise the receiver's boundary independently of the server's earlier send cutoff.
		cancel := protocol.RTTCalibration{Kind: protocol.RTTCalibrationCancel, ID: 1}
		client.receive(t, protocol.LaneGeneration{LaneID: 2, Generation: 2}, cancel, 100)
		client.apply(t)
		if !client.paused() {
			t.Fatal("a mismatched generation canceled preparation")
		}
		client.receive(t, protocol.LaneGeneration{LaneID: 2, Generation: 1}, cancel, 200)
		client.apply(t)
		if _, ok := (<-client.writes).request.Build(300); ok || client.paused() || len(client.cancels) != 0 {
			t.Fatal("a queued Probe survived withdrawal or the client echoed Cancel")
		}
	})
}

func TestMeasurementCoordinatorCancelAfterProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := newMeasurementFixture(t, true, 2)
		server := newMeasurementFixture(t, false, 2)
		other := protocol.LaneGeneration{LaneID: 2, Generation: 1}
		prepareMeasurement(t, client, server)
		probe := client.write(t, 100)
		cancel := protocol.RTTCalibration{Kind: protocol.RTTCalibrationCancel, ID: probe.value.ID}
		client.receive(t, other, cancel, 150)
		client.apply(t)
		if !client.paused() {
			t.Fatal("a server Cancel retracted an exposed Probe")
		}
		probe.deliver(t, server, 200)
		deadline := server.scheduler.measurementDeadline
		server.receive(t, other, cancel, 220)
		server.apply(t)
		reply := server.write(t, 250)
		server.receive(t, other, cancel, 300)
		server.apply(t)
		if !server.paused() || reply.value.HoldMicros == 0 || server.scheduler.measurementDeadline != deadline {
			t.Fatal("late Cancel retracted a timed hold")
		}
		reply.deliver(t, client, 400)
		client.apply(t)
		result := client.write(t, 450)
		result.sent()
		client.apply(t)
		result.deliver(t, server, 500)
		server.apply(t)
		if len(client.cancels) != 0 || server.paused() || server.lanes[1].minimumRTTMicros != 250 {
			t.Fatal("late Cancel prevented independent timing publication")
		}
	})
}

func TestMeasurementCoordinatorQueuedInvitation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := newMeasurementFixture(t, false, 2)
		server.preferred = 2
		server.scheduler.measurements.request(server.target)
		server.receive(t, server.target, protocol.RTTCalibration{Kind: protocol.RTTCalibrationBegin, ID: 1}, 0)
		server.apply(t)
		if len(server.writes) != 2 {
			t.Fatal("expected a pending standalone Hint and a primary invitation")
		}
		if _, ok := (<-server.writes).request.Build(1); ok {
			t.Fatal("queued Hint survived a newer operation")
		}
		server.receive(t, server.target, protocol.RTTCalibration{Kind: protocol.RTTCalibrationCancel, ID: 1}, 1)
		// A local proof loss before the scheduler processes release must not echo the peer's cancellation.
		server.scheduler.invalidateMeasurementDrain()
		if _, ok := (<-server.writes).request.Build(2); ok {
			t.Fatal("queued IncludeLane survived cancellation")
		}
		server.apply(t)
		if server.paused() || len(server.writes) != 0 || len(server.cancels) != 0 {
			t.Fatal("canceled invitation retained preparation or echoed Cancel")
		}
	})
}
