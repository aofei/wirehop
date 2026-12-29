package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyFaultTimes(t *testing.T) {
	for _, tt := range []struct {
		name                      string
		dropped, recovered        float64
		wantDropped, wantRestored float64
		wantErr                   bool
	}{
		{name: "Stall", dropped: 5.01, recovered: 9.02, wantDropped: 5, wantRestored: 9},
		{name: "ShortStall", dropped: 6, recovered: 8, wantDropped: 5, wantRestored: 9, wantErr: true},
		{name: "ShortOutage", dropped: 6, recovered: 16, wantDropped: 5, wantRestored: 17, wantErr: true},
		{name: "ReversedRouteEvents", dropped: 5.9, recovered: 5.1, wantDropped: 5, wantRestored: 6, wantErr: true},
		{name: "ImmediateRoam", dropped: 5.01, recovered: 5.02, wantDropped: 5, wantRestored: 5},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			for name, at := range map[string]float64{"dropped": tt.dropped, "recovered": tt.recovered} {
				if err := os.WriteFile(filepath.Join(directory, "path-"+name+".txt"),
					fmt.Appendf(nil, "%.9f\n", 100+at), 0600); err != nil {
					t.Fatal(err)
				}
			}
			err := verifyFaultTimes(directory, 100, "path", tt.wantDropped, tt.wantRestored)
			if (err != nil) != tt.wantErr {
				t.Fatalf("verifyFaultTimes() = %v, want error %v", err, tt.wantErr)
			}
		})
	}
}

func TestVerifyAsymmetricStallQdiscs(t *testing.T) {
	for _, tt := range []struct {
		name, role, phase, old, replacement, missing, want string
	}{
		{name: "FastPathOnly"},
		{name: "MissingSnapshot", missing: "client-qdisc-before-recovery.txt", want: "client-qdisc-before-recovery.txt"},
		{name: "MissingServerSnapshot", missing: "server-qdisc-initial.txt", want: "server-qdisc-initial.txt"},
		{name: "PartialLoss", phase: "stalled", old: "loss 100%", replacement: "loss 10%", want: "fast path stall"},
		{name: "AlreadyDropped", phase: "before-recovery", old: "dropped 7", replacement: "dropped 6", want: "no additional"},
		{
			name:        "DropCounterOverflow",
			phase:       "before-recovery",
			old:         "dropped 7",
			replacement: "dropped 18446744073709551616",
			want:        "value out of range",
		},
		{name: "MissingFastPath", phase: "initial", old: "10:", replacement: "11:", want: "fast path: missing queue"},
		{name: "MissingSlowPath", phase: "initial", old: "20:", replacement: "21:", want: "slow path: missing queue"},
		{name: "ShortFastQueue", phase: "initial", old: "limit 1000", replacement: "limit 10", want: "healthy fast path"},
		{name: "ShortSlowQueue", phase: "stalled", old: "1000 delay 150ms", replacement: "10 delay 150ms", want: "slow path"},
		{name: "SlowPathLost", phase: "before-recovery", old: "150ms", replacement: "150ms loss 100%", want: "slow path"},
		{name: "NotRestored", phase: "final", old: "5ms", replacement: "5ms loss 100%", want: "healthy fast path"},
		{name: "ServerFastLoss", role: "server", phase: "final", old: "5ms", replacement: "5ms loss 100%", want: "healthy fast path"},
		{name: "ServerSlowRate", role: "server", phase: "initial", old: "20Mbit", replacement: "40Mbit", want: "slow path"},
		{name: "UnusedFastPath", phase: "final", old: "200 bytes", replacement: "0 bytes", want: "shaped traffic"},
		{name: "UnusedSlowPath", role: "server", phase: "final", old: "100 bytes", replacement: "0 bytes", want: "shaped traffic"},
		{
			name:        "ByteCounterOverflow",
			role:        "server",
			phase:       "final",
			old:         "200 bytes",
			replacement: "18446744073709551616 bytes",
			want:        "value out of range",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			writeAsymmetricStallEvidence(t, directory)
			if tt.missing != "" {
				if err := os.Remove(filepath.Join(directory, tt.missing)); err != nil {
					t.Fatal(err)
				}
			} else if tt.phase != "" {
				replaceQdiscEvidence(t, directory, cmp.Or(tt.role, "client"), tt.phase, tt.old, tt.replacement)
			}
			err := verifyAsymmetricStallQdiscs(directory)
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Fatalf("verifyAsymmetricStallQdiscs() = %v, want %q", err, tt.want)
			}
		})
	}
}

func writeAsymmetricStallEvidence(t *testing.T, directory string) {
	t.Helper()
	for _, phase := range []struct {
		role, name, settings string
		drops                int
	}{
		{"client", "initial", "delay 5ms rate 100Mbit", 0},
		{"client", "stalled", "loss 100% rate 100Mbit", 6},
		{"client", "before-recovery", "loss 100% rate 100Mbit", 7},
		{"client", "final", "delay 5ms rate 100Mbit", 7},
		{"server", "initial", "delay 5ms rate 100Mbit", 0},
		{"server", "final", "delay 5ms rate 100Mbit", 0},
	} {
		contents := fmt.Sprintf("qdisc netem 10: parent 1:1 limit 1000 %s\n"+
			" Sent 200 bytes 2 pkt (dropped %d, overlimits 0 requeues 0)\n"+
			"qdisc netem 20: parent 1:2 limit 1000 delay 150ms rate 20Mbit\n"+
			" Sent 100 bytes 1 pkt (dropped 0, overlimits 0 requeues 0)\n",
			phase.settings, phase.drops)
		path := filepath.Join(directory, phase.role+"-qdisc-"+phase.name+".txt")
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestVerifyRTTStepFaultDuration(t *testing.T) {
	directory := t.TempDir()
	writeRTTStepEvidence(t, directory)
	for name, value := range map[string]string{
		"client-delay-raised.txt":   "1700000011\n",
		"client-delay-restored.txt": "1700000039\n",
	} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	flow := directionalFlow(60)
	attachReceiverCounters(&flow, "tcp-rtt-step-bidir")
	_, err := verifyRTTStep(directory, "tcp-rtt-step-bidir", flow)
	if err == nil || !strings.Contains(err.Error(), "RTT fault lasted") {
		t.Fatalf("accepted a shortened RTT fault: %v", err)
	}
}

func TestVerifyRTTStepBoundaryJitter(t *testing.T) {
	for _, tt := range []struct {
		name   string
		offset float64
	}{
		{name: "EarlierMillisecond", offset: -0.001},
		{name: "Earlier43Microseconds", offset: -0.000043},
		{name: "Original"},
		{name: "Later43Microseconds", offset: 0.000043},
		{name: "LaterMillisecond", offset: 0.001},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			writeRTTStepEvidence(t, directory)
			flow := directionalFlow(60)
			for index := 40; index < 60; index++ {
				flow.ServerOutput.Intervals[index].Sum.Bytes = 240_000
			}
			flow.ServerOutput.Intervals[57].Sum.Bytes = 400_000
			shiftReceiverIntervals(flow.ServerOutput, tt.offset)
			attachReceiverCounters(&flow, "tcp-rtt-step")
			measurements, err := verifyRTTStep(directory, "tcp-rtt-step", flow)
			if err != nil {
				t.Fatal(err)
			}
			if math.Abs(*measurements[2].LowerFraction-0.26) > 0.001 {
				t.Fatalf("boundary jitter changed the measured recovery: %+v", measurements[2])
			}
		})
	}
}

func TestVerifyRTTStepHistoricalRun77NeedsCounterEvidence(t *testing.T) {
	data, err := os.ReadFile("testdata/rtt-step-run77-forward.json")
	if err != nil {
		t.Fatal(err)
	}
	var receiver flowResult
	if err := json.Unmarshal(data, &receiver); err != nil {
		t.Fatal(err)
	}
	receiver.Started = 1_700_000_000
	directory := t.TempDir()
	writeRTTStepEvidence(t, directory)
	_, err = verifyRTTStep(directory, "tcp-multipath-rtt-step", flowResult{Started: receiver.Started, ServerOutput: &receiver})
	if err == nil || !strings.Contains(err.Error(), "counter evidence") {
		t.Fatalf("accepted historical intervals as exact counter evidence: %v", err)
	}
}

func shiftReceiverIntervals(receiver *flowResult, offset float64) {
	for index := range receiver.Intervals {
		sample := &receiver.Intervals[index].Sum
		if index > 0 {
			sample.Start += offset
		}
		sample.End += offset
	}
}

func TestVerifyRecoveryDirections(t *testing.T) {
	for _, tt := range []struct {
		name, scenario, wantErr string
		mutate                  func(*flowResult)
	}{
		{name: "Forward", scenario: "tcp-asymmetric-stall"},
		{
			name:     "Reverse",
			scenario: "tcp-asymmetric-stall-reverse",
			mutate: func(flow *flowResult) {
				for index := range flow.Intervals {
					flow.Intervals[index].Sum = flow.Intervals[index].Reverse
				}
				flow.ServerOutput = nil
			},
		},
		{name: "Bidirectional", scenario: "tcp-asymmetric-stall-bidir"},
		{
			name:     "ForwardSenderOnly",
			scenario: "tcp-asymmetric-stall",
			wantErr:  "missing completed receiver",
			mutate:   func(flow *flowResult) { flow.ServerOutput = nil },
		},
		{name: "ReverseSenderOnly", scenario: "tcp-asymmetric-stall-reverse", wantErr: "missing completed receiver"},
		{
			name:     "BidirectionalReverseStalled",
			scenario: "tcp-asymmetric-stall-bidir",
			wantErr:  "reverse direction",
			mutate: func(flow *flowResult) {
				for index := 15; index < 20; index++ {
					flow.Intervals[index].Reverse.Bytes = 0
				}
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			flow := directionalFlow(20)
			if tt.mutate != nil {
				tt.mutate(&flow)
			}
			attachReceiverCounters(&flow, tt.scenario)
			_, err := verifyRecovery(tt.scenario, flow)
			if tt.wantErr == "" && err != nil || tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("verifyRecovery() = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestVerifyRecoveryPacedBaseline(t *testing.T) {
	const scenario = "tcp-asymmetric-stall-paced-bidir"
	flow := directionalFlow(20)
	for i := range 4 {
		flow.ServerOutput.Intervals[i].Sum.Bytes = 2_500_000
		flow.Intervals[i].Reverse.Bytes = 2_500_000
	}
	attachReceiverCounters(&flow, scenario)
	if _, err := verifyRecovery(scenario, flow); err != nil {
		t.Fatal(err)
	}
	flow.Intervals[3].Reverse.Bytes--
	attachReceiverCounters(&flow, scenario)
	_, err := verifyRecovery(scenario, flow)
	if err == nil || !strings.Contains(err.Error(), "reverse direction: baseline") {
		t.Fatalf("accepted insufficient reverse baseline: %v", err)
	}
}

func TestVerifyRecoveryWindows(t *testing.T) {
	for _, tt := range []struct {
		name, scenario string
		start, end     int
		staggered      bool
	}{
		{name: "HighRTT", scenario: "tcp-multipath-rtt-step-bidir", start: 28, end: 38},
		{name: "StaggeredHighRTT", scenario: "tcp-multipath-rtt-step-bidir", start: 29, end: 38, staggered: true},
		{name: "RestoredRTT", scenario: "tcp-multipath-rtt-step-bidir", start: 50, end: 58},
		{name: "PathRecovery", scenario: "tcp-asymmetric-stall-bidir", start: 15, end: 20},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Miss just one deadline by a single byte. Full delivery in every other window and in the
			// opposite direction must not mask the shortfall.
			flow := directionalFlow(scenarioWorkload(tt.scenario).Duration)
			for i := tt.start; i < tt.end; i++ {
				flow.Intervals[i].Reverse.Bytes = 250_000
			}
			flow.Intervals[tt.end-1].Reverse.Bytes--
			attachReceiverCounters(&flow, tt.scenario)
			var measurements []throughputMeasurement
			var err error
			if strings.Contains(tt.scenario, "-rtt-step") {
				directory := t.TempDir()
				writeRTTStepEvidence(t, directory)
				if tt.staggered {
					path := filepath.Join(directory, "server-delay-raised.txt")
					if err := os.WriteFile(path, []byte("1700000011\n"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				measurements, err = verifyRTTStep(directory, tt.scenario, flow)
			} else {
				measurements, err = verifyRecovery(tt.scenario, flow)
			}
			if err == nil || !strings.Contains(err.Error(), "reverse direction") {
				t.Fatalf("missed independent reverse recovery failure: %v", err)
			}
			failed := 0
			for _, m := range measurements {
				if m.Status != "pass" {
					if m.Direction != "reverse" || m.Start != float64(tt.start) || m.End != float64(tt.end) ||
						m.Status != "below-threshold" {
						t.Fatalf("unexpected failed window: %+v", m)
					}
					failed++
				}
			}
			if failed != 1 {
				t.Fatalf("failed windows = %d, want 1", failed)
			}
		})
	}
}

func TestVerifyScenarioBufferedSender(t *testing.T) {
	for _, tt := range []struct{ name, scenario string }{
		{name: "Forward", scenario: "tcp-asymmetric-stall"},
		{name: "Bidirectional", scenario: "tcp-asymmetric-stall-bidir"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			writeAsymmetricStallEvidence(t, directory)
			flow := directionalFlow(20)
			flow.End.Received.Bytes, flow.End.ReverseReceived.Bytes = 15_000_000, 20_000_000
			for index := 15; index < 20; index++ {
				flow.ServerOutput.Intervals[index].Sum.Bytes = 0
			}
			for name, contents := range map[string]string{
				"path-dropped.txt":       "1700000005\n",
				"path-recovered.txt":     "1700000009\n",
				"client-tcp-sockets.txt": "0 0 local:1 remote:51822\n0 0 local:2 remote:51823\n",
			} {
				if err := os.WriteFile(filepath.Join(directory, name), []byte(contents), 0600); err != nil {
					t.Fatal(err)
				}
			}
			attachReceiverCounters(&flow, tt.scenario)
			measurements, err := verifyScenario(directory, tt.scenario, flow)
			if err == nil || !strings.Contains(err.Error(), "forward direction") {
				t.Fatalf("sender buffering satisfied recovery: %v", err)
			}
			if measurements[1].LowerBytes != 0 || measurements[1].Status != "no-progress" {
				t.Fatalf("zero receiver progress was not reported: %+v", measurements)
			}
		})
	}
}

func TestVerifyScenarioIndependentFailures(t *testing.T) {
	directory := t.TempDir()
	writeRTTStepEvidence(t, directory)
	flow := directionalFlow(60)
	flow.End.Received.Bytes, flow.End.ReverseReceived.Bytes = 1, 1
	for index := 40; index < 60; index++ {
		flow.ServerOutput.Intervals[index].Sum.Bytes = 0
	}
	for index := 10; index < 40; index++ {
		flow.Intervals[index].Reverse.Bytes = 0
	}
	for name, contents := range map[string]string{
		"client-tcp-sockets.txt":       "0 0 local:1 remote:51822\n0 0 local:2 remote:51822\n",
		"client-tcp-sockets-after.txt": "0 0 local:3 remote:51822\n0 0 local:2 remote:51822\n",
	} {
		if err := os.WriteFile(filepath.Join(directory, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	attachReceiverCounters(&flow, "tcp-multipath-rtt-step-bidir")
	measurements, err := verifyScenario(directory, "tcp-multipath-rtt-step-bidir", flow)
	for _, want := range []string{"forward direction", "reverse direction", "carrier socket identities changed"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("missing independent failure %q: %v", want, err)
		}
	}
	if len(measurements) != 6 {
		t.Fatalf("reported %d windows, want all six", len(measurements))
	}
}

func TestReadTimestamp(t *testing.T) {
	for _, tt := range []struct{ name, value string }{
		{name: "NotANumber", value: "NaN"},
		{name: "PositiveInfinity", value: "+Inf"},
		{name: "NegativeInfinity", value: "-Inf"},
		{name: "Zero", value: "0"},
		{name: "Negative", value: "-1"},
		{name: "Invalid", value: "invalid"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "event.txt")
			if err := os.WriteFile(path, []byte(tt.value+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := readTimestamp(path); err == nil {
				t.Fatalf("accepted invalid timestamp %q", tt.value)
			}
		})
	}
}
