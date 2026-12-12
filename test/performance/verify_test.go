package main

import (
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyEvidence(t *testing.T) {
	for _, tt := range []struct {
		name, file, content, wantError string
	}{
		{name: "Healthy"},
		{name: "ClientFailed", file: "client-exit.txt", content: "124\n", wantError: "client-exit.txt"},
		{name: "MissingExitStatus", file: "client-exit.txt", content: "", wantError: "client-exit.txt"},
		{name: "Reconnected", file: "client-after.txt", content: "TcpActiveOpens 6 0\n", wantError: "unexpected TCP active opens"},
		{name: "MissingCounter", file: "client-after.txt", content: "TcpPassiveOpens 2 0\n", wantError: "missing TCP active-open"},
		{name: "MissingCarrier", file: "client-tcp-sockets-after.txt", content: "", wantError: "carrier counts"},
		{name: "ReplacedPreopenedCarrier", file: "client-tcp-sockets-after.txt", content: "0 0 192.0.2.1:40002 192.0.2.2:51822\n0 0 192.0.2.1:40001 192.0.2.2:51823\n", wantError: "socket identities changed"},
		{name: "ReorderedSnapshot", file: "client-tcp-sockets-after.txt", content: "0 20 192.0.2.1:40001 192.0.2.2:51823\n0 30 192.0.2.1:40000 192.0.2.2:51822\n"},
		{name: "Dropped", file: "router-qdisc.txt", content: "qdisc prio 1:\n dropped 1\n dropped 0\n dropped 0\n", wantError: "router dropped"},
		{name: "BypassedRouter", file: "router-qdisc.txt", content: "qdisc prio 1:\n dropped 0\n dropped 0\n dropped 0\n", wantError: "missing traffic"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			writeEvidence(t, directory, "HighCapacity", "Both")
			if tt.file != "" {
				writeFixture(t, directory, tt.file, tt.content)
			}
			err := verifyEvidence(directory, "HighCapacity", "Both", 100, false)
			if tt.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("verification = %v, want %q", err, tt.wantError)
			}
		})
	}
}

func TestVerifyShaping(t *testing.T) {
	const queues = "qdisc prio 1: root\n Sent 756 bytes (dropped 0)\n" +
		"qdisc netem 10: parent 1:1 limit 8192 delay 5ms rate 10Mbit seed 1\n Sent 120 bytes (dropped 0)\n" +
		"qdisc netem 20: parent 1:2 limit 8192 delay 150ms rate 100Mbit seed 2\n Sent 636 bytes (dropped 0)\n"
	for _, tt := range []struct {
		name, path, old, replacement, wantError string
	}{
		{name: "LowTrafficElsewhere", path: "Low", old: "Sent 120 bytes", replacement: "Sent 64 bytes", wantError: "fewer bytes"},
		{name: "HighTrafficElsewhere", path: "High", old: "Sent 636 bytes", replacement: "Sent 64 bytes", wantError: "fewer bytes"},
		{name: "WrongRate", path: "Both", old: "rate 100Mbit", replacement: "rate 10Mbit", wantError: "rate 100Mbit"},
		{name: "WrongDelay", path: "Both", old: "delay 5ms", replacement: "delay 50ms", wantError: "delay 5ms"},
		{name: "WrongQueueLimit", path: "Both", old: "limit 8192", replacement: "limit 1000", wantError: "limit 8192"},
		{name: "WrongParent", path: "Both", old: "parent 1:2", replacement: "parent 1:3", wantError: "parent 1:2"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := verifyShaping(queues, "HighCapacity", tt.path, 100); err != nil {
				t.Fatal(err)
			}
			snapshot := strings.Replace(queues, tt.old, tt.replacement, 1)
			if err := verifyShaping(snapshot, "HighCapacity", tt.path, 100); err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("verification = %v, want %q", err, tt.wantError)
			}
		})
	}
}

func TestVerifyComparison(t *testing.T) {
	for _, tt := range []struct {
		name          string
		combined      float64
		seconds       float64
		badRepetition bool
		wantError     string
	}{
		{name: "RetainsBestPath", combined: 95, seconds: 20},
		{name: "ExactThreshold", combined: 85, seconds: 20},
		{name: "BelowThreshold", combined: 84.999, seconds: 20, wantError: "less than 85 percent"},
		{name: "ReintroducesSpillover", combined: 20, seconds: 20, wantError: "less than 85 percent"},
		{name: "IncompleteFlow", combined: 95, seconds: 10, wantError: "incomplete flow"},
		{name: "MedianConcealsCollapse", combined: 95, seconds: 20, badRepetition: true, wantError: "a combined flow retains less"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			for _, profile := range []string{"HighCapacity", "LowCapacity"} {
				for _, path := range []string{"Low", "High", "Both"} {
					for repetition := 1; repetition <= 3; repetition++ {
						directory := filepath.Join(root, fmt.Sprintf("%s-%d-%s", profile, repetition, path))
						if err := os.Mkdir(directory, 0700); err != nil {
							t.Fatal(err)
						}
						writeEvidence(t, directory, profile, path)
						rate := 100.0
						if path == "Both" {
							rate = tt.combined
							if tt.badRepetition && repetition == 2 {
								rate = 20
							}
						}
						writeFlowFixture(t, directory, rate, tt.seconds)
					}
				}
			}
			err := verify(root, 3)
			if tt.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("verification = %v, want %q", err, tt.wantError)
			} else {
				for _, profile := range []string{"HighCapacity", "LowCapacity"} {
					if !strings.Contains(err.Error(), profile) {
						t.Fatalf("verification concealed the %s failure: %v", profile, err)
					}
				}
			}
		})
	}
}

func TestCompareBaseline(t *testing.T) {
	for _, tt := range []struct {
		name                          string
		rate                          float64
		baselineDrops, candidateDrops bool
		wantError                     bool
	}{
		{name: "RetainsBaseline", rate: 95},
		{name: "AllPathsRegressTogether", rate: 10, wantError: true},
		{name: "BaselineDropsAreEvidence", rate: 95, baselineDrops: true},
		{name: "CandidateDropsFail", rate: 95, candidateDrops: true, wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			candidate, baseline := t.TempDir(), t.TempDir()
			for _, root := range []string{candidate, baseline} {
				for _, profile := range []string{"HighCapacity", "LowCapacity"} {
					for _, path := range []string{"Low", "High", "Both"} {
						directory := filepath.Join(root, profile+"-1-"+path)
						if err := os.Mkdir(directory, 0700); err != nil {
							t.Fatal(err)
						}
						writeEvidence(t, directory, profile, path)
						if root == baseline && tt.baselineDrops || root == candidate && tt.candidateDrops {
							encoded, err := os.ReadFile(filepath.Join(directory, "router-qdisc.txt"))
							if err != nil {
								t.Fatal(err)
							}
							writeFixture(t, directory, "router-qdisc.txt", strings.Replace(string(encoded), "dropped 0", "dropped 10", 1))
						}
						rate := 100.0
						if root == candidate {
							rate = tt.rate
						}
						writeFlowFixture(t, directory, rate, 20)
					}
				}
			}
			err := compareBaseline(candidate, baseline, 1)
			if (err != nil) != tt.wantError {
				t.Fatalf("baseline comparison = %v, want error %t", err, tt.wantError)
			}
			if tt.name == "AllPathsRegressTogether" {
				for _, profile := range []string{"HighCapacity", "LowCapacity"} {
					for _, path := range []string{"Low", "High", "Both"} {
						if !strings.Contains(err.Error(), profile+" path="+path) {
							t.Fatalf("baseline comparison concealed %s/%s: %v", profile, path, err)
						}
					}
				}
				writeFlowFixture(t, filepath.Join(candidate, "HighCapacity-1-Both"), 1, 20)
				command := exec.Command(os.Args[0], "-test.run=^TestPerformanceVerifierChild$")
				command.Env = append(os.Environ(), "WIREHOP_TEST_PERFORMANCE_CANDIDATE="+candidate,
					"WIREHOP_TEST_PERFORMANCE_BASELINE="+baseline)
				output, err := command.CombinedOutput()
				if failure, ok := err.(*exec.ExitError); !ok || failure.ExitCode() != 1 {
					t.Fatalf("verifier exit = %v, output: %s", err, output)
				}
				for _, profile := range []string{"HighCapacity", "LowCapacity"} {
					if !strings.Contains(string(output), profile+" combined/best=") {
						t.Fatalf("verifier concealed profile summary: %s", output)
					}
					for _, path := range []string{"Low", "High", "Both"} {
						if !strings.Contains(string(output), profile+" path="+path+" candidate/baseline=") {
							t.Fatalf("verifier concealed baseline comparison: %s", output)
						}
					}
				}
				if !strings.Contains(string(output), "minimum-repetition=1") ||
					!strings.Contains(string(output), "a combined flow retains less than 85 percent") {
					t.Fatalf("verifier concealed the original failure: %s", output)
				}
			}
		})
	}
}

func TestPerformanceVerifierChild(t *testing.T) {
	candidate := os.Getenv("WIREHOP_TEST_PERFORMANCE_CANDIDATE")
	if candidate == "" {
		return
	}
	os.Args = []string{"verify", candidate, "1"}
	if baseline := os.Getenv("WIREHOP_TEST_PERFORMANCE_BASELINE"); baseline != "" {
		os.Args = append(os.Args, baseline)
	}
	main()
}

func TestVerifyCollectsEvidenceFailures(t *testing.T) {
	root := t.TempDir()
	for _, profile := range []string{"HighCapacity", "LowCapacity"} {
		for _, path := range []string{"Low", "High", "Both"} {
			for repetition := 1; repetition <= 3; repetition++ {
				directory := filepath.Join(root, fmt.Sprintf("%s-%d-%s", profile, repetition, path))
				if err := os.Mkdir(directory, 0700); err != nil {
					t.Fatal(err)
				}
				writeEvidence(t, directory, profile, path)
				writeFlowFixture(t, directory, 100, 20)
			}
		}
	}
	writeFixture(t, filepath.Join(root, "HighCapacity-1-Low"), "flow.json", "{}\n")
	writeFixture(t, filepath.Join(root, "HighCapacity-2-Low"), "client-after.txt", "TcpActiveOpens 6 0\n")
	writeFixture(t, filepath.Join(root, "HighCapacity-1-Both"), "router-qdisc.txt",
		"qdisc prio 1:\n dropped 1\n dropped 0\n dropped 0\n")
	writeFixture(t, filepath.Join(root, "HighCapacity-2-High"), "harness-error.txt", "observer interrupted\n")
	replaceFlowFixture(t, filepath.Join(root, "HighCapacity-3-Both"), `"blksize":131072`, `"blksize":16384`)
	replaceFlowFixture(t, filepath.Join(root, "LowCapacity-2-Low"), `"duration":20`, `"duration":21`)
	writeFixture(t, filepath.Join(root, "LowCapacity-3-High"), "flow.json", "{}\n")
	for _, check := range []struct {
		name string
		run  func() error
	}{
		{name: "WithinCandidate", run: func() error { return verify(root, 3) }},
		{name: "AgainstBaseline", run: func() error { return compareBaseline(root, root, 3) }},
	} {
		t.Run(check.name, func(t *testing.T) {
			err := check.run()
			if err == nil {
				t.Fatal("invalid repetitions passed verification")
			}
			for _, name := range []string{
				"HighCapacity-1-Low", "HighCapacity-2-Low", "HighCapacity-1-Both", "HighCapacity-2-High",
				"HighCapacity-3-Both", "LowCapacity-2-Low", "LowCapacity-3-High",
			} {
				if !strings.Contains(err.Error(), name) {
					t.Fatalf("verification concealed %s: %v", name, err)
				}
			}
		})
	}
}

const latencyFixture = `{"sent":2000,"received":2000,"lost":0,"p50_rtt_ms":10,"p95_rtt_ms":20,` +
	`"p99_rtt_ms":30,"max_rtt_ms":40,"requested_duration_seconds":20,"actual_duration_seconds":20,` +
	`"requested_interval_seconds":0.01,"actual_interval_seconds":0.01,"requested_size_bytes":64,` +
	`"actual_size_bytes":64,"drain_timeout_seconds":2}`

func TestVerifyLatency(t *testing.T) {
	for _, role := range []string{"Client", "Server"} {
		t.Run("MissingResults/"+role, func(t *testing.T) {
			directory := t.TempDir()
			writeFixture(t, directory, "latency-"+strings.ToLower(role)+".log", "")
			if _, err := verifyLatency(directory, 20); err == nil || !strings.Contains(err.Error(), "latency.json") {
				t.Fatalf("verification = %v, want missing latency result", err)
			}
		})
	}

	for _, tt := range []struct {
		name, old, replacement string
		wantError              string
	}{
		{name: "Healthy"},
		{name: "LossIsReported", old: `"received":2000,"lost":0`, replacement: `"received":1990,"lost":10`},
		{name: "DelayedTimer", old: `"sent":2000,"received":2000`, replacement: `"sent":1999,"received":1999`},
		{name: "MoreThanDrain", old: `"max_rtt_ms":40`, replacement: `"max_rtt_ms":2500`},
		{name: "ExcessSends", old: `"sent":2000,"received":2000`, replacement: `"sent":2001,"received":2001`, wantError: "incomplete latency"},
		{name: "MissingReplies", old: `"received":2000,"lost":0`, replacement: `"received":0,"lost":2000`, wantError: "incomplete latency"},
		{name: "MissingLoss", old: `"lost":0,`, wantError: "incomplete latency"},
		{name: "InconsistentLoss", old: `"lost":0`, replacement: `"lost":10`, wantError: "incomplete latency"},
		{name: "TooManyReplies", old: `"received":2000`, replacement: `"received":2001`, wantError: "incomplete latency"},
		{name: "DifferentDuration", old: `requested_duration_seconds":20`, replacement: `requested_duration_seconds":60`, wantError: "latency workload"},
		{name: "ShortMeasurement", old: `actual_duration_seconds":20`, replacement: `actual_duration_seconds":1`, wantError: "incomplete latency"},
		{name: "DifferentInterval", old: `requested_interval_seconds":0.01`, replacement: `requested_interval_seconds":1`, wantError: "latency workload"},
		{name: "ImpossibleInterval", old: `actual_interval_seconds":0.01`, replacement: `actual_interval_seconds":1`, wantError: "incomplete latency"},
		{name: "DifferentSize", old: `actual_size_bytes":64`, replacement: `actual_size_bytes":128`, wantError: "latency workload"},
		{name: "DifferentDrain", old: `drain_timeout_seconds":2`, replacement: `drain_timeout_seconds":0`, wantError: "latency workload"},
		{name: "ReorderedQuantiles", old: `"p50_rtt_ms":10`, replacement: `"p50_rtt_ms":30`, wantError: "invalid latency quantiles"},
		{name: "MissingQuantile", old: `"p50_rtt_ms":10,`, wantError: "invalid latency quantiles"},
		{name: "AfterDrain", old: `"max_rtt_ms":40`, replacement: `"max_rtt_ms":22001`, wantError: "invalid latency quantiles"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			encoded := latencyFixture
			if tt.old != "" {
				if strings.Count(encoded, tt.old) != 1 {
					t.Fatalf("latency fixture must contain exactly one %q", tt.old)
				}
				encoded = strings.Replace(encoded, tt.old, tt.replacement, 1)
			}
			writeFixture(t, directory, "latency.json", encoded+"\n")
			enabled, err := verifyLatency(directory, 20)
			if tt.wantError == "" {
				if !enabled || err != nil {
					t.Fatalf("verifyLatency() = %t, %v, want true, nil", enabled, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("verification = %v, want %q", err, tt.wantError)
			}
		})
	}
}

// writeEvidence creates complete healthy carrier and router evidence for a comparison case.
func writeEvidence(t *testing.T, directory, profile, path string) {
	t.Helper()
	var sockets string
	var lowBytes, highBytes uint64
	if path != "High" {
		sockets += "0 0 192.0.2.1:40000 192.0.2.2:51822\n"
		lowBytes = 1000000000
	}
	if path != "Low" {
		sockets += "0 0 192.0.2.1:40001 192.0.2.2:51823\n"
		highBytes = 1000000000
	}
	writeFixture(t, directory, "client-tcp-sockets.txt", sockets)
	writeFixture(t, directory, "client-exit.txt", "0\n")
	writeFixture(t, directory, "client-tcp-sockets-after.txt", sockets)
	writeFixture(t, directory, "client-before.txt", "TcpActiveOpens 3 0\n")
	writeFixture(t, directory, "client-after.txt", "TcpActiveOpens 5 0\n")
	lowRate, highRate := 10, 100
	if profile == "LowCapacity" {
		lowRate, highRate = 100, 10
	}
	writeFixture(t, directory, "router-qdisc.txt", fmt.Sprintf("qdisc prio 1:\n Sent %d bytes (dropped 0)\n"+
		"qdisc netem 10: parent 1:1 limit 8192 delay 5ms rate %dMbit\n Sent %d bytes (dropped 0)\n"+
		"qdisc netem 20: parent 1:2 limit 8192 delay 150ms rate %dMbit\n Sent %d bytes (dropped 0)\n",
		lowBytes+highBytes, lowRate, lowBytes, highRate, highBytes))
}

// writeFlowFixture writes a forward TCP flow with consistent receiver bytes, duration, and Mbit/s.
func writeFlowFixture(t *testing.T, directory string, rate, seconds float64) {
	t.Helper()
	bytes := uint64(math.Round(rate * 1e6 * seconds / 8))
	writeFixture(t, directory, "flow.json", fmt.Sprintf(
		`{"start":{"test_start":{"protocol":"TCP","num_streams":1,"blksize":131072,"duration":20,`+
			`"omit":0,"reverse":0,"bidir":0,"bytes":0,"blocks":0,"target_bitrate":0,"fqrate":0}},`+
			`"end":{"sum_sent":{"seconds":%g},`+
			`"sum_received":{"bytes":%d,"bits_per_second":%.9f,"seconds":%g}}}`+"\n",
		seconds, bytes, rate*1e6, seconds))
}

// writeFixture writes one verifier input and fails the test on any filesystem error.
func writeFixture(t *testing.T, directory, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(directory, name), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}
