package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyRekey(t *testing.T) {
	for _, tt := range []struct {
		name      string
		handshake int
		wantError bool
	}{
		{name: "InitialHandshake", handshake: 100, wantError: true},
		{name: "Rekey", handshake: 220},
		{name: "FinalSecond", handshake: 240},
		{name: "ResultCollection", handshake: 260, wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			if err := os.WriteFile(filepath.Join(directory, "flow-start.txt"), []byte("100\n"), 0600); err != nil {
				t.Fatal(err)
			}
			data := fmt.Appendf(nil, "peer %d\n", tt.handshake)
			if err := os.WriteFile(filepath.Join(directory, "client-handshake.txt"), data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := verifyRekey(directory, 140); (err != nil) != tt.wantError {
				t.Fatalf("verifyRekey() = %v, want error %t", err, tt.wantError)
			}
		})
	}
}

func TestVerifyResultWorkload(t *testing.T) {
	for _, tt := range []struct {
		name, old, replacement, want string
	}{
		{name: "Complete"},
		{name: "MissingWorkload", old: `"test_start"`, replacement: `"ignored"`, want: "workload"},
		{name: "WrongDuration", old: `"duration":20`, replacement: `"duration":1`, want: "workload"},
		{name: "WrongProtocol", old: `"protocol":"UDP"`, replacement: `"protocol":"TCP"`, want: "workload"},
		{name: "WrongDirection", old: `"reverse":0`, replacement: `"reverse":1`, want: "workload"},
		{name: "WrongRate", old: `"target_bitrate":20000000`, replacement: `"target_bitrate":1000000`, want: "workload"},
		{name: "WrongBlockSize", old: `"blksize":1200`, replacement: `"blksize":128`, want: "workload"},
		{name: "ShortSender", old: `"seconds":20`, replacement: `"seconds":1`, want: "duration"},
		{name: "ShortReceiver", old: `"seconds":21`, replacement: `"seconds":1`, want: "duration"},
		{name: "ScheduledThreshold", old: `"bytes":49800000`, replacement: `"bytes":47500000`},
		{name: "BelowScheduledThreshold", old: `"bytes":49800000`, replacement: `"bytes":47499999`, want: "UDP delivery"},
		{name: "SentThreshold", old: `"bytes":49998000`, replacement: `"bytes":52421052`},
		{name: "BelowSentThreshold", old: `"bytes":49998000`, replacement: `"bytes":52421053`, want: "UDP delivery"},
		{name: "MoreReceivedThanSent", old: `"bytes":49998000`, replacement: `"bytes":49798800`, want: "UDP delivery"},
		{name: "MissingSentBytes", old: `"bytes":49998000`, replacement: `"bytes":0`, want: "UDP delivery"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			data := `{"started_boottime":100,"start":{"started_boottime":100,"test_start":` +
				`{"protocol":"UDP","duration":20,"reverse":0,"num_streams":1,"target_bitrate":20000000,"blksize":1200}},` +
				`"end":{"sum_sent":{"bytes":49998000,"seconds":20},"sum_received":{"bytes":49800000,"seconds":21}}}`
			if tt.old != "" {
				if strings.Count(data, tt.old) != 1 {
					t.Fatalf("fixture must contain exactly one %q", tt.old)
				}
				data = strings.Replace(data, tt.old, tt.replacement, 1)
			}
			for name, content := range map[string]string{
				"flow.json":        data,
				"client-exit.txt":  "0\n",
				"client-after.txt": "TcpActiveOpens 1\n",
			} {
				if err := os.WriteFile(filepath.Join(directory, name), []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err := verifyResult(directory, "native-udp")
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Fatalf("verifyResult() = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestVerifyResult(t *testing.T) {
	for _, tt := range []struct {
		name, scenario string
		replace        map[string]string
		remove         string
		missingEnd     bool
		want           []string
	}{
		{name: "Complete"},
		{name: "ShortReverseSender", want: []string{"transfer duration"}},
		{name: "ShortReverseReceiver", want: []string{"transfer duration"}},
		{name: "ClientExit", replace: map[string]string{"client-exit.txt": "7"}, want: []string{"client-exit.txt records process exit 7"}},
		{name: "ServerExit", replace: map[string]string{"server-flow-exit.txt": "7"}, want: []string{"server-flow-exit.txt records process exit 7"}},
		{name: "MissingClientExit", remove: "client-exit.txt", want: []string{"client-exit.txt"}},
		{name: "MissingServer", remove: "server-flow.json", want: []string{"server-flow.json", "forward direction"}},
		{name: "IncompleteServer", replace: map[string]string{"server-flow.json": `{"started_boottime":1700000000,"start":{"started_boottime":1700000000}}`}, want: []string{"server-flow.json: transfer did not complete"}},
		{name: "IntervalsWithoutServerCompletion", missingEnd: true, want: []string{"server-flow.json: transfer did not complete"}},
		{
			name: "MalformedClientAndChurn",
			replace: map[string]string{
				"flow.json":                    "{invalid",
				"client-tcp-sockets-after.txt": "0 0 local:3 remote:51822\n0 0 local:2 remote:51822\n",
			},
			want: []string{"flow.json", "carrier socket identities changed"},
		},
		{
			name: "MissingProducerOriginAndChurn",
			replace: map[string]string{
				"flow.json":                    `{"started_boottime":1700000000}`,
				"client-tcp-sockets-after.txt": "0 0 local:3 remote:51822\n0 0 local:2 remote:51822\n",
			},
			want: []string{"producer measurement origin", "carrier socket identities changed"},
		},
		{name: "HarnessFailure", replace: map[string]string{"harness-error.txt": "server observations did not complete"}, want: []string{"test harness: server observations"}},
		{name: "Reverse", scenario: "tcp-multipath-rtt-step-reverse"},
		{name: "ReverseMissingServer", scenario: "tcp-multipath-rtt-step-reverse", remove: "server-flow.json", want: []string{"server-flow.json"}},
		{
			name:     "ReverseServerError",
			scenario: "tcp-multipath-rtt-step-reverse",
			replace: map[string]string{
				"server-flow.json": `{"started_boottime":1700000000,"error":"server interrupted","end":{"sum_sent":{"bytes":1}}}`,
			},
			want: []string{"server interrupted"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			directory := t.TempDir()
			writeRTTStepEvidence(t, directory)
			flow := rttStepDirectionalFlow()
			flow.End.Received.Bytes, flow.End.ReverseReceived.Bytes = 60_000_000, 60_000_000
			flow.ServerOutput.End.Received.Bytes, flow.ServerOutput.End.Sent.Bytes = 60_000_000, 60_000_000
			scenario := tt.scenario
			if scenario == "" {
				scenario = "tcp-multipath-rtt-step-bidir"
			}
			flow.Start.Workload = flowWorkload{
				Protocol:  "TCP",
				Streams:   1,
				BlockSize: 128 * 1024,
				Duration:  60,
				Bidir:     1,
			}
			flow.End.Sent.Seconds, flow.End.Received.Seconds = 60, 60
			flow.End.ReverseSent.Seconds, flow.End.ReverseReceived.Seconds = 60, 60
			if tt.name == "ShortReverseSender" {
				flow.End.ReverseSent.Seconds = 20
			}
			if tt.name == "ShortReverseReceiver" {
				flow.End.ReverseReceived.Seconds = 20
			}
			after := "TcpActiveOpens 6\n"
			if strings.HasSuffix(scenario, "-reverse") {
				flow.Start.Workload.Bidir, flow.Start.Workload.Reverse = 0, 1
				flow.End.ReverseSent.Seconds, flow.End.ReverseReceived.Seconds = 0, 0
				for index := range flow.Intervals {
					flow.Intervals[index].Sum = flow.Intervals[index].Reverse
					flow.Intervals[index].Reverse = flowInterval{}
					flow.ServerOutput.Intervals[index].Sum = flow.ServerOutput.Intervals[index].Reverse
					flow.ServerOutput.Intervals[index].Reverse = flowInterval{}
				}
				flow.ServerOutput.End.Received.Bytes = 0
				after = "TcpActiveOpens 5\n"
			}
			attachReceiverCounters(&flow, scenario)
			for _, direction := range receiverDirections(scenario, &flow) {
				role := "server"
				receiver := direction.receiver
				if direction.name == "reverse" {
					role, receiver = "client", &flow
				}
				if direction.name == "reverse" && strings.HasSuffix(scenario, "-bidir") {
					receiver.End.Received.Sender = new(true)
					receiver.End.ReverseReceived.Sender = new(false)
				} else {
					receiver.End.Received.Sender = new(false)
				}
				writeReceiverTrace(t, directory, role, receiver.Receiver)
			}
			if tt.missingEnd {
				flow.ServerOutput.End.Received.Bytes = 0
				flow.ServerOutput.End.Sent.Bytes = 0
			}
			for name, result := range map[string]*flowResult{"flow.json": &flow, "server-flow.json": flow.ServerOutput} {
				data, err := json.Marshal(result)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(directory, name), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			for name, data := range map[string]string{
				"client-exit.txt": "0", "server-flow-exit.txt": "0",
				"client-tcp-sockets.txt":       "0 0 local:1 remote:51822\n0 0 local:2 remote:51822\n",
				"client-tcp-sockets-after.txt": "0 0 local:1 remote:51822\n0 0 local:2 remote:51822\n",
				"client-before.txt":            "TcpActiveOpens 3\n", "client-after.txt": after,
			} {
				if err := os.WriteFile(filepath.Join(directory, name), []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			for name, data := range tt.replace {
				if err := os.WriteFile(filepath.Join(directory, name), []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if tt.remove != "" {
				if err := os.Remove(filepath.Join(directory, tt.remove)); err != nil {
					t.Fatal(err)
				}
			}
			_, measurements, err := verifyResult(directory, scenario)
			if len(tt.want) == 0 && err != nil {
				t.Fatal(err)
			}
			for _, want := range tt.want {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("verifyResult() = %v, want %q", err, want)
				}
			}
			if tt.name == "MalformedClientAndChurn" && len(measurements) != 0 {
				t.Fatal("calculated throughput from malformed input")
			}
		})
	}
}
