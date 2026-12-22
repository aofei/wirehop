package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/carrier"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/wgpacket"
)

func TestLaneSendControlRejectsData(t *testing.T) {
	lane := newTestLane(t, newTestCarrier(), newTestEndpoint())
	frame, err := protocol.MarshalData(protocol.Data{Payload: probePadding[:]})
	if err != nil {
		t.Fatal(err)
	}
	if lane.SendControl(frame, nil) {
		t.Fatal("SendControl accepted a Data frame")
	}
}

func TestLaneWriteTerminal(t *testing.T) {
	failure, err := protocol.MarshalErrorFrame(protocol.ErrorInfo{
		Code:        protocol.ErrorProtocolViolation,
		Disposition: protocol.RejectLane,
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := protocol.MarshalLaneProgress(protocol.LaneProgress{LaneID: 2, Generation: 1, DataFrames: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name string
		last protocol.Frame
	}{
		{name: "CloseSession", last: protocol.Frame{Type: protocol.FrameCloseSession}},
		{name: "Error", last: failure},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTestCarrier()
				lane := newTestLane(t, c, newTestEndpoint())
				defer lane.store.discard()
				var completed []protocol.FrameType
				for _, frame := range []protocol.Frame{report, tt.last, report} {
					if !lane.SendControl(frame, func() { completed = append(completed, frame.Type) }) {
						t.Fatal("control queue full")
					}
				}
				data := schedulerTransmission(1, wgpacket.TransportData, time.Now().Add(time.Second))
				if err := lane.store.push(data); err != nil {
					t.Fatal(err)
				}
				// Delay supervisor cancellation so the writer must enforce finality on its own.
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- lane.write(ctx) }()
				synctest.Wait()
				if len(c.writes) != 1 || len(done) != 1 {
					t.Fatalf("writes = %d, writer exited = %t", len(c.writes), len(done) == 1)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				batch := <-c.writes
				if len(batch) != 2 || batch[0].Type != report.Type || batch[1].Type != tt.last.Type ||
					len(completed) != 2 || completed[0] != report.Type || completed[1] != tt.last.Type {
					t.Fatalf("batch = %v, completed = %v", batch, completed)
				}
			})
		})
	}
}

func TestLaneReadTerminal(t *testing.T) {
	failure, err := protocol.MarshalErrorFrame(protocol.ErrorInfo{
		Code:        protocol.ErrorProtocolViolation,
		Disposition: protocol.RejectLane,
	})
	if err != nil {
		t.Fatal(err)
	}
	ping, err := protocol.MarshalTimingPing(protocol.TimingPing{ID: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, last := range []protocol.Frame{{Type: protocol.FrameCloseSession}, failure} {
		carrier := newTestCarrier()
		lane := newTestLane(t, carrier, newTestEndpoint())
		lane.closeSession = func() {}
		// A carrier can return a complete prefix and a transport error in the same read.
		lane.carrier = &prefixErrorCarrier{testCarrier: carrier, frames: []protocol.Frame{last, ping}}
		err := lane.read(t.Context())
		if last.Type == protocol.FrameCloseSession && !errors.Is(err, ErrRemoteClosed) {
			t.Fatalf("CloseSession returned %v", err)
		}
		if last.Type == protocol.FrameError {
			if _, ok := errors.AsType[*RemoteError](err); !ok {
				t.Fatalf("Error returned %v", err)
			}
		}
		if lane.progress.pingID != 0 || len(lane.pong) != 0 {
			t.Fatalf("processed Ping after terminal frame %d", last.Type)
		}
	}
}

func TestLaneRunBufferedTerminal(t *testing.T) {
	syncFrame, err := protocol.MarshalClockSync(protocol.ClockSync{ClientSendMicros: 1, ClientReceiveMicros: 3})
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name        string
		disposition protocol.ErrorDisposition
		retired     bool
		wantCloses  int
	}{
		{name: "CloseSession", wantCloses: 1},
		{name: "SessionError", disposition: protocol.RejectSession, wantCloses: 1},
		{name: "LaneError", disposition: protocol.RejectLane},
		{name: "RetiredGeneration", retired: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				last := protocol.Frame{Type: protocol.FrameCloseSession}
				if tt.disposition != 0 {
					frame, err := protocol.MarshalErrorFrame(protocol.ErrorInfo{
						Code:        protocol.ErrorProtocolViolation,
						Disposition: tt.disposition,
					})
					if err != nil {
						t.Fatal(err)
					}
					last = frame
				}
				c := newTestCarrier()
				c.dataWriteErr = io.ErrClosedPipe
				lane := newTestLane(t, c, newTestEndpoint())
				defer lane.store.discard()
				lane.carrier = &prefixErrorCarrier{testCarrier: c, frames: []protocol.Frame{syncFrame, last}}
				lane.admissionTiming = AdmissionTiming{ReceiveMicros: 2, SendMicros: 2}
				lane.clockSyncTimeout = time.Second
				// Both frames are already in the reader's batch when the writer fails or the scheduler retires the lane.
				lane.clockSynced = func() { <-c.done }
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(context.Canceled)
				closed := 0
				lane.closeSession = func() {
					closed++
					cancel(context.Canceled)
				}
				result := make(chan error, 1)
				go func() { result <- lane.Run(ctx) }()
				synctest.Wait()
				if tt.retired {
					cancel(ErrLaneAbandoned)
				} else {
					pushFlightCreditPacket(t, lane.store, 1, 1452, time.Now().Add(time.Second))
				}
				err := <-result
				if closed != tt.wantCloses {
					t.Fatalf("session close calls = %d, want %d", closed, tt.wantCloses)
				}
				switch {
				case tt.retired:
					if !errors.Is(err, ErrLaneAbandoned) {
						t.Fatalf("Run() = %v, want lane abandonment", err)
					}
				case tt.disposition == 0:
					if !errors.Is(err, ErrRemoteClosed) {
						t.Fatalf("Run() = %v, want peer close", err)
					}
				default:
					if remote, ok := errors.AsType[*RemoteError](err); !ok || remote.Disposition != tt.disposition {
						t.Fatalf("Run() = %v, want remote disposition %d", err, tt.disposition)
					}
				}
			})
		})
	}
}

func TestLaneWriteControlBatch(t *testing.T) {
	t.Run("Fairness", func(t *testing.T) {
		for _, tt := range []struct {
			name         string
			timingFrames int
			reservedPong bool
		}{
			{name: "FullBudget"},
			{name: "RemainingBudget", timingFrames: 3},
			{name: "ReservedPong", timingFrames: 1, reservedPong: true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				carrier := newTestCarrier()
				carrier.writes = make(chan []protocol.Frame, 2*maximumConsecutiveControlFrames)
				lane := newTestLane(t, carrier, newTestEndpoint())
				control, err := protocol.MarshalLaneProgress(protocol.LaneProgress{LaneID: protocol.LaneID(1), Generation: 1})
				if err != nil {
					t.Fatal(err)
				}
				pong, err := protocol.MarshalTimingPong(protocol.TimingPong{ID: 1})
				if err != nil {
					t.Fatal(err)
				}
				for range tt.timingFrames {
					if tt.reservedPong {
						ping, err := protocol.MarshalTimingPing(protocol.TimingPing{ID: 1})
						if err != nil {
							t.Fatal(err)
						}
						if err := lane.readPing(ping); err != nil {
							t.Fatal(err)
						}
						continue
					}
					if !lane.SendControl(pong, nil) {
						t.Fatal("failed to queue a timing frame")
					}
				}
				for range maximumConsecutiveControlFrames + 1 {
					if !lane.SendControl(control, nil) {
						t.Fatal("SendControl() rejected a bounded test write")
					}
				}
				transmission := schedulerTransmission(1, wgpacket.TransportData, time.Now().Add(time.Second))
				if err := lane.store.push(transmission); err != nil {
					t.Fatal(err)
				}

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				result := make(chan error, 1)
				go func() { result <- lane.write(ctx) }()
				controlFrames := 0
				for {
					select {
					case batch := <-carrier.writes:
						if len(batch) < 1 || len(batch) > maximumConsecutiveControlFrames {
							t.Fatalf("invalid carrier batch size %d", len(batch))
						}
						if batch[0].Type == protocol.FrameData {
							if controlFrames != maximumConsecutiveControlFrames {
								t.Fatalf("control frames before data = %d, want %d", controlFrames,
									maximumConsecutiveControlFrames)
							}
							cancel()
							if err := <-result; !errors.Is(err, context.Canceled) {
								t.Fatalf("write() error = %v, want %v", err, context.Canceled)
							}
							return
						}
						controlFrames += len(batch)
					case <-time.After(time.Second):
						cancel()
						t.Fatal("timed out waiting for a data write")
					}
				}
			})
		}
	})

	t.Run("ExpiredCalibrationBeforeClose", func(t *testing.T) {
		carrier := newTestCarrier()
		lane := newTestLane(t, carrier, newTestEndpoint())
		lane.SendRTTCalibration(RTTCalibrationWrite{
			Build: func(uint64) (protocol.RTTCalibration, bool) { return protocol.RTTCalibration{}, false },
			Sent:  func() { t.Fatal("expired calibration reported success") },
		})
		lane.SendControl(protocol.Frame{Type: protocol.FrameCloseSession}, nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := lane.write(ctx); err != nil {
			t.Fatal(err)
		}
		if len(carrier.writes) != 1 {
			t.Fatalf("carrier writes = %d, want 1", len(carrier.writes))
		}
		if batch := <-carrier.writes; len(batch) != 1 || batch[0].Type != protocol.FrameCloseSession {
			t.Fatalf("unexpected final batch: %v", batch)
		}
	})

	t.Run("TimingBoundary", func(t *testing.T) {
		carrier := newTestCarrier()
		lane := newTestLane(t, carrier, newTestEndpoint())
		report, err := protocol.MarshalLaneProgress(protocol.LaneProgress{LaneID: 1, Generation: 1})
		if err != nil {
			t.Fatal(err)
		}
		ping, err := protocol.MarshalTimingPing(protocol.TimingPing{ID: 1})
		if err != nil {
			t.Fatal(err)
		}
		lane.SendControl(report, nil)
		lane.SendControl(ping, nil)
		lane.SendControl(report, nil)
		count, _, err := lane.writeControlBatch(context.Background(), <-lane.control, maximumConsecutiveControlFrames)
		if err != nil || count != 2 {
			t.Fatalf("count=%d error=%v", count, err)
		}
		batch := <-carrier.writes
		if len(batch) != 2 || batch[1].Type != protocol.FramePing || len(lane.control) != 1 {
			t.Fatal("timing frame was followed by additional queued work")
		}
	})

	t.Run("NoWaitAndSuccessfulCallback", func(t *testing.T) {
		carrier := newTestCarrier()
		lane := newTestLane(t, carrier, newTestEndpoint())
		frame, err := protocol.MarshalLaneProgress(protocol.LaneProgress{LaneID: protocol.LaneID(1), Generation: 1})
		if err != nil {
			t.Fatal(err)
		}
		called := false
		lane.SendControl(frame, func() { called = true })
		count, _, err := lane.writeControlBatch(context.Background(), <-lane.control, maximumConsecutiveControlFrames)
		if err != nil || count != 1 || !called {
			t.Fatalf("count=%d error=%v callback=%t", count, err, called)
		}
	})

	t.Run("FailedWriteSuppressesCallbacks", func(t *testing.T) {
		carrier := newTestCarrier()
		lane := newTestLane(t, carrier, newTestEndpoint())
		frame, err := protocol.MarshalLaneProgress(protocol.LaneProgress{LaneID: protocol.LaneID(1), Generation: 1})
		if err != nil {
			t.Fatal(err)
		}
		called := 0
		for range 3 {
			lane.SendControl(frame, func() { called++ })
		}
		carrier.writes = make(chan []protocol.Frame)
		carrier.Close()
		count, _, err := lane.writeControlBatch(context.Background(), <-lane.control, maximumConsecutiveControlFrames)
		if err == nil || count != 3 || called != 0 {
			t.Fatalf("count=%d error=%v callbacks=%d", count, err, called)
		}
	})

	t.Run("PartialCarrierWrite", func(t *testing.T) {
		writer, reader := net.Pipe()
		defer writer.Close()
		defer reader.Close()
		lane := &Lane{
			carrier:      carrier.NewStreamConn(writer),
			clock:        &testClock{now: 1000},
			control:      make(chan controlWrite, maximumConsecutiveControlFrames),
			writeTimeout: time.Second,
		}
		frame, err := protocol.MarshalLaneProgress(protocol.LaneProgress{LaneID: protocol.LaneID(1), Generation: 1})
		if err != nil {
			t.Fatal(err)
		}
		expected, err := protocol.MarshalFrame(frame)
		if err != nil {
			t.Fatal(err)
		}
		called := 0
		for range 3 {
			if !lane.SendControl(frame, func() { called++ }) {
				t.Fatal("failed to queue a control frame")
			}
		}
		prefix := make([]byte, len(expected))
		readDone := make(chan error, 1)
		go func() {
			_, err := io.ReadFull(reader, prefix)
			reader.Close()
			readDone <- err
		}()
		count, _, err := lane.writeControlBatch(context.Background(), <-lane.control, maximumConsecutiveControlFrames)
		if err == nil || count != 3 || called != 0 {
			t.Fatalf("partial write: count %d, callbacks %d, error %v", count, called, err)
		}
		if err := <-readDone; err != nil || !bytes.Equal(prefix, expected) {
			t.Fatalf("partial write did not deliver exactly one frame: %v", err)
		}
		for _, frame := range lane.controlBatch {
			if frame.Payload != nil || frame.Type != 0 {
				t.Fatal("partial write retained frame storage")
			}
		}
	})

	t.Run("Boundaries", func(t *testing.T) {
		for _, boundary := range []protocol.FrameType{
			protocol.FrameClockSync,
			protocol.FramePing,
			protocol.FramePong,
			protocol.FrameRTTCalibration,
			protocol.FrameAbandonLane,
			protocol.FrameCloseSession,
			protocol.FrameError,
		} {
			for _, preceding := range []bool{false, true} {
				carrier := newTestCarrier()
				lane := newTestLane(t, carrier, newTestEndpoint())
				ordinary := protocol.Frame{Type: protocol.FrameLaneProgress}
				if preceding {
					lane.SendControl(ordinary, nil)
				}
				lane.SendControl(protocol.Frame{Type: boundary}, nil)
				lane.SendControl(ordinary, nil)
				count, terminal, err := lane.writeControlBatch(t.Context(), <-lane.control, maximumConsecutiveControlFrames)
				wantTerminal := boundary == protocol.FrameCloseSession || boundary == protocol.FrameError
				if terminal != wantTerminal {
					t.Fatalf("boundary %d: terminal = %t, want %t", boundary, terminal, wantTerminal)
				}
				want := 1
				if preceding {
					want = 2
				}
				if err != nil || count != want || len(lane.control) != 1 {
					t.Fatalf("boundary %d: count %d, error %v", boundary, count, err)
				}
				frames := <-carrier.writes
				if len(frames) != want || frames[want-1].Type != boundary {
					t.Fatalf("boundary %d: incorrect batch", boundary)
				}
			}
		}
	})

	t.Run("QueueOrderAfterWrite", func(t *testing.T) {
		carrier := newTestCarrier()
		lane := newTestLane(t, carrier, newTestEndpoint())
		var order []int
		for index := range 3 {
			lane.SendControl(protocol.Frame{Type: protocol.FrameLaneProgress}, func() {
				if len(carrier.writes) != 1 {
					t.Fatal("callback ran before carrier write completion")
				}
				order = append(order, index)
			})
		}
		count, _, err := lane.writeControlBatch(context.Background(), <-lane.control, maximumConsecutiveControlFrames)
		for _, frame := range lane.controlBatch {
			if frame.Payload != nil || frame.Type != 0 {
				t.Fatal("completed batch retained frame storage")
			}
		}
		if err != nil || count != 3 || len(order) != 3 {
			t.Fatalf("count %d, order %v, error %v", count, order, err)
		}
		for index, value := range order {
			if value != index {
				t.Fatal("callbacks changed queue order")
			}
		}
	})

	t.Run("BuilderFailure", func(t *testing.T) {
		carrier := newTestCarrier()
		lane := newTestLane(t, carrier, newTestEndpoint())
		called := false
		lane.SendControl(protocol.Frame{Type: protocol.FrameLaneProgress}, func() { called = true })
		want := errors.New("scripted builder failure")
		lane.control <- controlWrite{build: func(uint64) (protocol.Frame, error) { return protocol.Frame{}, want }}
		count, _, err := lane.writeControlBatch(context.Background(), <-lane.control, maximumConsecutiveControlFrames)
		for _, frame := range lane.controlBatch {
			if frame.Payload != nil || frame.Type != 0 {
				t.Fatal("failed builder retained frame storage")
			}
		}
		if !errors.Is(err, want) || count != 1 || called || len(carrier.writes) != 0 {
			t.Fatalf("failed batch changed progress: count %d, error %v", count, err)
		}
	})
}
