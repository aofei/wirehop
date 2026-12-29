// Command verify checks completed kernel WireGuard flows and prints goodput, retransmissions, or UDP delivery.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// flowWorkload identifies the iperf3 workload requested by a kernel test.
type flowWorkload struct {
	Protocol  string
	Streams   int `json:"num_streams"`
	BlockSize int `json:"blksize"`
	Duration  int
	Omit      int
	Reverse   int
	Bidir     int
	Bytes     uint64
	Blocks    uint64
	Bitrate   uint64 `json:"target_bitrate"`
	Pacing    uint64 `json:"fqrate"`
}

// flowResult contains the iperf3 fields needed to distinguish completed transfers from nominal test completion.
type flowResult struct {
	Error        string
	Intervals    []flowIntervalResult
	Started      float64        `json:"started_boottime"`
	ServerOutput *flowResult    `json:"-"`
	Receiver     *receiverTrace `json:"-"`
	Start        struct {
		Started  float64      `json:"started_boottime"`
		Workload flowWorkload `json:"test_start"`
	}
	End struct {
		Received        flowSummary `json:"sum_received"`
		Sent            flowSummary `json:"sum_sent"`
		ReverseReceived flowSummary `json:"sum_received_bidir_reverse"`
		ReverseSent     flowSummary `json:"sum_sent_bidir_reverse"`
	}
}

// flowSummary contains the final counters and duration for one endpoint and direction.
type flowSummary struct {
	Bytes       uint64
	Seconds     float64
	Sender      *bool
	Retransmits uint64
}

// flowIntervalResult contains the directions reported for one measurement period.
type flowIntervalResult struct {
	Sum     flowInterval
	Reverse flowInterval `json:"sum_bidir_reverse"`
}

// flowInterval describes one direction's completed iperf3 reporting interval.
type flowInterval struct {
	Bytes  uint64
	Start  float64
	End    float64
	Sender *bool
}

// flowDirection selects counter evidence from the endpoint receiving one direction of traffic.
type flowDirection struct {
	name     string
	receiver *flowResult
}

// receiverTrace records bounded application counter updates on the shared boot clock.
type receiverTrace struct {
	Type    string          `json:"type"`
	Stream  int             `json:"stream_id"`
	Started int64           `json:"started_boottime_ns"`
	Ended   int64           `json:"ended_boottime_ns"`
	Total   uint64          `json:"total_bytes"`
	Count   int             `json:"count"`
	Error   *bool           `json:"error"`
	Events  []receiverEvent `json:"-"`
}

// receiverEvent brackets the actual byte-counter update without assuming uniform delivery in a reporting bin.
type receiverEvent struct {
	Began int64  `json:"began_boottime_ns"`
	Ended int64  `json:"ended_boottime_ns"`
	Bytes uint64 `json:"bytes"`
}

// throughputWindow identifies a phase relative to the client's shared measurement origin.
type throughputWindow struct {
	name       string
	start, end float64
}

// throughputMeasurement preserves conservative delivery bounds for one explicitly bounded phase.
type throughputMeasurement struct {
	Direction     string   `json:"direction"`
	Phase         string   `json:"phase"`
	Start         float64  `json:"start_seconds"`
	End           float64  `json:"end_seconds"`
	Covered       float64  `json:"covered_seconds"`
	LowerBytes    uint64   `json:"received_bytes_lower"`
	UpperBytes    uint64   `json:"received_bytes_upper"`
	LowerRate     float64  `json:"bits_per_second_lower"`
	UpperRate     float64  `json:"bits_per_second_upper"`
	LowerFraction *float64 `json:"baseline_fraction_lower,omitempty"`
	UpperFraction *float64 `json:"baseline_fraction_upper,omitempty"`
	Status        string   `json:"status"`
}

// throughputRoundoff permits float64 roundoff at exact throughput-ratio boundaries.
const throughputRoundoff = 1e-12

// qdiscStatsPattern captures settings, sent bytes, and cumulative packet drops after a queue's identity.
const qdiscStatsPattern = ` ([^\n]*)\n Sent ([0-9]+) bytes [0-9]+ pkt \(dropped ([0-9]+),`

// rttStepQdiscPattern matches the root netem used for RTT changes.
var rttStepQdiscPattern = regexp.MustCompile(`(?m)^qdisc netem 10: root` + qdiscStatsPattern)

// firstChildQdiscPattern matches the fast path or the netem below the capacity test's rate limiter.
var firstChildQdiscPattern = regexp.MustCompile(`(?m)^qdisc netem 10: parent 1:1` + qdiscStatsPattern)

// secondChildQdiscPattern matches the slow path of the asymmetric tests.
var secondChildQdiscPattern = regexp.MustCompile(`(?m)^qdisc netem 20: parent 1:2` + qdiscStatsPattern)

// capacityChangeQdiscPatterns extract the root TBF and child netem configuration and cumulative counters.
var capacityChangeQdiscPatterns = [2]*regexp.Regexp{
	regexp.MustCompile(`(?m)^qdisc tbf 1: root` + qdiscStatsPattern),
	firstChildQdiscPattern,
}

// main validates every requested scenario and exits unsuccessfully if any transfer failed or made no progress.
func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: verify RESULTS_DIRECTORY CASE ...")
		os.Exit(2)
	}
	failed := false
	for _, scenario := range os.Args[2:] {
		directory := filepath.Join(os.Args[1], scenario)
		flow, measurements, err := verifyResult(directory, scenario)
		udp := strings.HasSuffix(scenario, "-udp")
		for _, measurement := range measurements {
			reference := ""
			if measurement.LowerFraction != nil {
				reference = fmt.Sprintf(" baseline=[%.4f,%.4f]%%", *measurement.LowerFraction*100, *measurement.UpperFraction*100)
			}
			fmt.Printf("%s: %s %s window=[%.6f,%.6f] coverage=%.6fs receiver=[%.6f,%.6f] Mbit/s%s status=%s\n",
				scenario, measurement.Direction, measurement.Phase, measurement.Start, measurement.End,
				measurement.Covered, measurement.LowerRate/1e6, measurement.UpperRate/1e6, reference, measurement.Status)
		}
		report := struct {
			Scenario     string                  `json:"scenario"`
			Measurements []throughputMeasurement `json:"measurements"`
			Error        string                  `json:"error,omitempty"`
		}{
			Scenario:     scenario,
			Measurements: measurements,
		}
		if err != nil {
			report.Error = err.Error()
		}
		encoded, reportError := json.MarshalIndent(report, "", "  ")
		if reportError == nil {
			reportError = os.WriteFile(filepath.Join(directory, "verification.json"), append(encoded, '\n'), 0644)
		}
		err = errors.Join(err, reportError)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", scenario, err)
			failed = true
			continue
		}
		goodput := float64(flow.End.Received.Bytes) * 8 / flow.End.Received.Seconds / 1e6
		if udp {
			fmt.Printf("%s: %.3f Mbit/s, %d of %d UDP bytes received\n",
				scenario, goodput, flow.End.Received.Bytes, flow.End.Sent.Bytes)
		} else {
			fmt.Printf("%s: %.3f Mbit/s, %d TCP retransmissions\n",
				scenario, goodput, flow.End.Sent.Retransmits)
		}
	}
	if failed {
		os.Exit(1)
	}
}

// verifyResult loads endpoint evidence and process results without hiding independent carrier failures.
func verifyResult(directory, scenario string) (flowResult, []throughputMeasurement, error) {
	flow, readError := loadFlow(filepath.Join(directory, "flow.json"))
	want := scenarioWorkload(scenario)
	// Allow one second for completion timing, as in the routed comparison.
	minimum := float64(want.Duration - 1)
	monitored := strings.Contains(scenario, "-rtt-step") || strings.Contains(scenario, "-capacity-change") ||
		strings.HasPrefix(scenario, "tcp-asymmetric-stall") || hasPathFault(scenario)
	failures := []error{readError}
	if monitored {
		server, err := loadFlow(filepath.Join(directory, "server-flow.json"))
		failures = append(failures, err)
		if err == nil {
			flow.ServerOutput = &server
			if !validTimestamp(server.Started) {
				failures = append(failures, fmt.Errorf("server-flow.json: missing valid data-start timestamp"))
			}
			if server.Error != "" {
				failures = append(failures, fmt.Errorf("server-flow.json: %s", server.Error))
			} else if server.Start.Workload != want {
				failures = append(failures, fmt.Errorf("server-flow.json: workload %+v, want %+v", server.Start.Workload, want))
			}
			// The client repeats the server's counters after result exchange. Compare the same endpoint's
			// totals, since data still in flight can make sender and receiver counts differ.
			checkServerCounter := func(operation string, local, reported flowSummary) {
				if local.Bytes == 0 || local.Seconds < minimum {
					failures = append(failures, fmt.Errorf("server-flow.json: incomplete %s, %d bytes in %.6fs (minimum %.0fs)",
						operation, local.Bytes, local.Seconds, minimum))
				} else if readError == nil && flow.Error == "" && server.Error == "" && local.Bytes != reported.Bytes {
					failures = append(failures, fmt.Errorf("server-flow.json: %s byte count %d differs from %d in flow.json",
						operation, local.Bytes, reported.Bytes))
				}
			}
			if want.Reverse == 0 {
				checkServerCounter("forward receive", server.End.Received, flow.End.Received)
			} else {
				checkServerCounter("reverse send", server.End.Sent, flow.End.Sent)
			}
			if want.Bidir != 0 {
				checkServerCounter("reverse send", server.End.ReverseSent, flow.End.ReverseSent)
			}
		}
		for _, direction := range receiverDirections(scenario, &flow) {
			role := "server"
			if direction.name == "reverse" {
				role = "client"
			}
			if direction.receiver != nil {
				trace, err := loadReceiverTrace(directory, role, direction.receiver)
				failures = append(failures, err)
				direction.receiver.Receiver = trace
			}
		}
	}
	var measurements []throughputMeasurement
	if readError == nil {
		if flow.Error == "" {
			if flow.Start.Workload != want {
				failures = append(failures, fmt.Errorf("flow.json: workload %+v, want %+v", flow.Start.Workload, want))
			}
			if flow.End.Sent.Bytes == 0 || want.Bidir != 0 && flow.End.ReverseSent.Bytes == 0 {
				failures = append(failures, fmt.Errorf("flow.json: no bytes sent in a requested direction"))
			}
			if flow.End.Sent.Seconds < minimum || flow.End.Received.Seconds < minimum ||
				want.Bidir != 0 && (flow.End.ReverseSent.Seconds < minimum || flow.End.ReverseReceived.Seconds < minimum) {
				failures = append(failures, fmt.Errorf("flow.json: incomplete transfer duration, require at least %.0f seconds", minimum))
			}
		}
		var err error
		measurements, err = verifyScenario(directory, scenario, flow)
		failures = append(failures, err)
	} else {
		failures = append(failures, verifyCarrier(directory, scenario))
		if strings.HasSuffix(scenario, "-fwmark") {
			failures = append(failures, verifyRouteExclusion(directory))
		}
	}
	exitFiles := []string{"client-exit.txt"}
	if monitored {
		exitFiles = append(exitFiles, "server-flow-exit.txt")
	}
	for _, name := range exitFiles {
		data, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			failures = append(failures, err)
			continue
		}
		status, err := strconv.Atoi(strings.TrimSpace(string(data)))
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", name, err))
		} else if status != 0 {
			failures = append(failures, fmt.Errorf("%s records process exit %d", name, status))
		}
	}
	data, err := os.ReadFile(filepath.Join(directory, "harness-error.txt"))
	if err == nil {
		failures = append(failures, fmt.Errorf("test harness: %s", strings.TrimSpace(string(data))))
	} else if !errors.Is(err, os.ErrNotExist) {
		failures = append(failures, err)
	}
	return flow, measurements, errors.Join(failures...)
}

// loadFlow decodes a result and requires producer-clock provenance unless the producer reported failure.
func loadFlow(path string) (flowResult, error) {
	var flow flowResult
	data, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(data, &flow)
	}
	if err == nil && flow.Error == "" && (!validTimestamp(flow.Started) || flow.Started != flow.Start.Started) {
		err = fmt.Errorf("missing or inconsistent producer measurement origin")
	}
	if err != nil {
		return flow, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return flow, nil
}

// scenarioWorkload describes the client workload independently of the saved result.
func scenarioWorkload(scenario string) flowWorkload {
	workload := flowWorkload{
		Protocol:  "TCP",
		Streams:   1,
		BlockSize: 128 * 1024,
		Duration:  20,
	}
	switch {
	case strings.HasSuffix(scenario, "-bidir"):
		workload.Bidir = 1
	case strings.HasSuffix(scenario, "-reverse"):
		workload.Reverse = 1
	}
	switch {
	case strings.HasSuffix(scenario, "-rekey"):
		workload.Duration = 140
	case strings.HasSuffix(scenario, "-outage"), strings.HasSuffix(scenario, "-roam"):
		workload.Duration = 40
	case strings.Contains(scenario, "-capacity-change"):
		workload.Duration, workload.BlockSize, workload.Bitrate = 40, 16*1024, 20e6
	case strings.Contains(scenario, "-rtt-step"):
		workload.Duration = 60
		if strings.HasSuffix(scenario, "-paced-bidir") {
			workload.Bitrate = 10e6
		}
	case scenario == "tcp-asymmetric-stall-paced-bidir":
		workload.Bitrate = 40e6
	case strings.HasSuffix(scenario, "-udp"):
		workload.Protocol, workload.BlockSize, workload.Bitrate = "UDP", 1200, 20e6
	case strings.Contains(scenario, "-slow"):
		workload.BlockSize = 16 * 1024
	}
	return workload
}

// verifyScenario checks independent assertions even when another assertion has already failed.
func verifyScenario(directory, scenario string, flow flowResult) ([]throughputMeasurement, error) {
	var failures []error
	var measurements []throughputMeasurement
	workload := scenarioWorkload(scenario)
	duration := float64(workload.Duration)
	if !validTimestamp(flow.Started) {
		failures = append(failures, fmt.Errorf("missing valid client data-start timestamp"))
	}
	if flow.Error != "" {
		failures = append(failures, fmt.Errorf("flow.json: %s", flow.Error))
	} else {
		checkDelivery := func(direction string, sent, received flowSummary) {
			if received.Bytes == 0 {
				failures = append(failures, fmt.Errorf("flow.json: %s receiver reported 0 bytes in %.6fs (%d sent)",
					direction, received.Seconds, sent.Bytes))
			}
		}
		if workload.Reverse != 0 {
			checkDelivery("reverse", flow.End.Sent, flow.End.Received)
		} else {
			checkDelivery("forward", flow.End.Sent, flow.End.Received)
		}
		if workload.Bidir != 0 {
			checkDelivery("reverse", flow.End.ReverseSent, flow.End.ReverseReceived)
		}
	}
	if strings.HasSuffix(scenario, "-rekey") {
		failures = append(failures, verifyRekey(directory, int64(duration)))
	}
	if workload.Protocol == "UDP" {
		scheduled := workload.Bitrate * uint64(workload.Duration) / 8
		sent, received := flow.End.Sent.Bytes, flow.End.Received.Bytes
		offered := max(scheduled, sent)
		minimum := offered - offered/20
		if received < minimum || received > sent {
			failures = append(failures, fmt.Errorf(
				"UDP delivery of %d bytes must reach %d without exceeding %d sent bytes (%d scheduled)",
				received, minimum, sent, scheduled))
		}
	}
	if strings.HasPrefix(scenario, "tcp-asymmetric-stall") {
		measured, err := verifyRecovery(scenario, flow)
		measurements = append(measurements, measured...)
		failures = append(failures, err)
		failures = append(failures, verifyFaultTimes(directory, flow.Started, "path", 5, 9))
		failures = append(failures, verifyAsymmetricStallQdiscs(directory))
	} else if hasPathFault(scenario) {
		prefix, recovered := "path", 9.0
		if strings.HasSuffix(scenario, "-prohibit") || strings.HasSuffix(scenario, "-blackhole") {
			prefix, recovered = "route", 6
		} else if strings.HasSuffix(scenario, "-outage") {
			recovered = 17
		} else if strings.HasSuffix(scenario, "-roam") {
			recovered = 5
		}
		failures = append(failures, verifyFaultTimes(directory, flow.Started, prefix, 5, recovered))
		measured, err := verifyProgress(scenario, flow, duration)
		measurements = append(measurements, measured...)
		failures = append(failures, err)
	}
	if strings.Contains(scenario, "-capacity-change") {
		failures = append(failures, verifyCapacityChangeFault(directory, flow.Started))
		measured, err := verifyRecovery(scenario, flow)
		measurements = append(measurements, measured...)
		failures = append(failures, err)
	}
	if strings.Contains(scenario, "-rtt-step") {
		measured, err := verifyRTTStep(directory, scenario, flow)
		measurements = append(measurements, measured...)
		failures = append(failures, err)
	}
	failures = append(failures, verifyCarrier(directory, scenario))
	if strings.HasSuffix(scenario, "-fwmark") {
		failures = append(failures, verifyRouteExclusion(directory))
	}
	return measurements, errors.Join(failures...)
}

// receiverDirections selects the receiving endpoint for every exercised traffic direction.
func receiverDirections(scenario string, flow *flowResult) []flowDirection {
	var directions []flowDirection
	if !strings.HasSuffix(scenario, "-reverse") {
		directions = append(directions, flowDirection{name: "forward", receiver: flow.ServerOutput})
	}
	if strings.HasSuffix(scenario, "-reverse") || strings.HasSuffix(scenario, "-bidir") {
		directions = append(directions, flowDirection{
			name:     "reverse",
			receiver: flow,
		})
	}
	return directions
}

// verifyRTTStep checks each exercised direction using its receiving endpoint's counter updates.
func verifyRTTStep(directory, scenario string, flow flowResult) ([]throughputMeasurement, error) {
	var measurements []throughputMeasurement
	var failures []error
	for _, direction := range receiverDirections(scenario, &flow) {
		measured, err := verifyRTTStepDirection(directory, direction.receiver, flow.Started)
		for index := range measured {
			measured[index].Direction = direction.name
		}
		measurements = append(measurements, measured...)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s direction: %w", direction.name, err))
		}
	}
	return measurements, errors.Join(failures...)
}

// verifyRTTStepDirection checks receiver throughput after a persistent RTT increase and its reversal at fixed capacity.
func verifyRTTStepDirection(directory string, receiver *flowResult, origin float64) ([]throughputMeasurement, error) {
	trace, err := receiverEvidence(receiver, origin)
	if err != nil {
		return nil, err
	}
	var raised, restored [2]float64
	for index, role := range []string{"client", "server"} {
		for _, change := range []struct {
			name string
			at   *float64
			want float64
		}{
			{name: "raised", at: &raised[index], want: 10},
			{name: "restored", at: &restored[index], want: 40},
		} {
			name := role + "-delay-" + change.name + ".txt"
			at, err := readTimestamp(filepath.Join(directory, name))
			if err != nil {
				return nil, err
			}
			*change.at = at - origin
			if math.Abs(*change.at-change.want) > 1 {
				return nil, fmt.Errorf("%s changed at %.6f seconds, expected %.0f +/- 1", name, *change.at, change.want)
			}
		}
		if math.Abs(restored[index]-raised[index]-30) > 1 {
			return nil, fmt.Errorf("%s RTT fault lasted %.6f seconds, expected 30 +/- 1", role, restored[index]-raised[index])
		}
		if err := verifyRTTStepQdiscs(directory, role); err != nil {
			return nil, err
		}
	}
	return measureThroughput(trace, origin, []throughputWindow{
		{name: "baseline", start: 2, end: min(raised[0], raised[1]) - 2},
		{name: "raised RTT", start: max(raised[0], raised[1]) + 18, end: min(restored[0], restored[1]) - 2},
		{name: "restored RTT", start: max(restored[0], restored[1]) + 10, end: 58},
	}, 5e6)
}

// loadReceiverTrace rejects incomplete evidence and checks conservation against the local receiver, including
// bidirectional sums.
func loadReceiverTrace(directory, role string, receiver *flowResult) (*receiverTrace, error) {
	paths, err := fs.Glob(os.DirFS(directory), role+"-receiver-*.jsonl")
	if err != nil {
		return nil, err
	}
	if len(paths) != 1 {
		return nil, fmt.Errorf("%s: require exactly one receiver counter trace, found %d", role, len(paths))
	}
	file, err := os.Open(filepath.Join(directory, paths[0]))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	var trace receiverTrace
	if err := decoder.Decode(&trace); err != nil {
		return nil, fmt.Errorf("%s receiver header: %w", role, err)
	}
	if trace.Type != "receiver_reads" || trace.Stream <= 0 || trace.Count < 0 || trace.Count > 1048576 ||
		trace.Error == nil || *trace.Error || trace.Started <= 0 || trace.Ended <= trace.Started ||
		!validTimestamp(receiver.Started) || math.Abs(float64(trace.Started)/1e9-receiver.Started) > 1e-6 {
		return nil, fmt.Errorf("%s: invalid receiver counter header", role)
	}
	var total uint64
	previous := trace.Started
	trace.Events = make([]receiverEvent, trace.Count)
	for index := range trace.Events {
		event := &trace.Events[index]
		if err := decoder.Decode(event); err != nil {
			return nil, fmt.Errorf("%s receiver event: %w", role, err)
		}
		if event.Began < previous || event.Ended < event.Began || event.Ended > trace.Ended ||
			event.Bytes == 0 || event.Bytes > math.MaxUint64-total {
			return nil, fmt.Errorf("%s: invalid receiver counter event", role)
		}
		previous = event.Ended
		total += event.Bytes
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%s: receiver counter trace has trailing or malformed records", role)
	}
	var localTotals []uint64
	for _, sum := range []flowSummary{receiver.End.Received, receiver.End.ReverseReceived} {
		if sum.Sender != nil && !*sum.Sender {
			localTotals = append(localTotals, sum.Bytes)
		}
	}
	var intervalTotal uint64
	for _, interval := range receiver.Intervals {
		found := 0
		for _, sum := range []flowInterval{interval.Sum, interval.Reverse} {
			if sum.Sender != nil && !*sum.Sender {
				if sum.Bytes > math.MaxUint64-intervalTotal {
					return nil, fmt.Errorf("%s: receiver interval counter overflow", role)
				}
				intervalTotal += sum.Bytes
				found++
			}
		}
		if found != 1 {
			return nil, fmt.Errorf("%s: ambiguous local receiver intervals", role)
		}
	}
	if len(localTotals) != 1 || total != trace.Total || total != localTotals[0] || intervalTotal != total {
		return nil, fmt.Errorf("%s: receiver events, intervals, and local final total do not conserve bytes", role)
	}
	return &trace, nil
}

// receiverEvidence requires completed counter evidence. Reporting intervals cannot reconstruct within-bin timing.
func receiverEvidence(receiver *flowResult, origin float64) (*receiverTrace, error) {
	if receiver == nil || receiver.Error != "" || !validTimestamp(receiver.Started) || !validTimestamp(origin) ||
		receiver.Receiver == nil {
		return nil, fmt.Errorf("missing completed receiver counter evidence")
	}
	return receiver.Receiver, nil
}

// measureThroughput passes only when the entire observed ratio range satisfies the unchanged 25 percent requirement.
func measureThroughput(trace *receiverTrace, origin float64, windows []throughputWindow, minimumBaseline float64) ([]throughputMeasurement, error) {
	var measurements []throughputMeasurement
	var failures []error
	var baseline throughputMeasurement
	baselineValid := false
	for index, window := range windows {
		measurement, err := measureWindow(trace, origin, window)
		if err != nil {
			failures = append(failures, err)
		} else {
			if index == 0 {
				baseline = measurement
				baselineValid = baseline.LowerRate > 0 &&
					(minimumBaseline == 0 || baseline.LowerRate/minimumBaseline+throughputRoundoff >= 1)
				if !baselineValid {
					measurement.Status = "invalid"
					failures = append(failures, fmt.Errorf("baseline receiver throughput lower bound is %.6f Mbit/s, require at least %.3f Mbit/s and positive delivery",
						baseline.LowerRate/1e6, minimumBaseline/1e6))
				}
			} else if !baselineValid {
				measurement.Status = "invalid"
			} else {
				lower := measurement.LowerRate / baseline.UpperRate
				upper := measurement.UpperRate / baseline.LowerRate
				measurement.LowerFraction, measurement.UpperFraction = &lower, &upper
				if upper+throughputRoundoff < 0.25 {
					measurement.Status = "below-threshold"
					if measurement.UpperBytes == 0 {
						measurement.Status = "no-progress"
					}
					failures = append(failures, fmt.Errorf("%s receiver throughput is at most %.4f percent of baseline, require at least 25 percent",
						window.name, upper*100))
				} else if lower+throughputRoundoff < 0.25 {
					measurement.Status = "inconclusive"
					failures = append(failures, fmt.Errorf("%s receiver counter bounds straddle the 25 percent threshold: [%.4f,%.4f] percent",
						window.name, lower*100, upper*100))
				}
			}
		}
		measurements = append(measurements, measurement)
	}
	return measurements, errors.Join(failures...)
}

// measureWindow counts definite and possible application deliveries in [start,end), preserving boundary uncertainty.
func measureWindow(trace *receiverTrace, origin float64, window throughputWindow) (throughputMeasurement, error) {
	measurement := throughputMeasurement{
		Phase:  window.name,
		Start:  window.start,
		End:    window.end,
		Status: "invalid",
	}
	if trace == nil || !validTimestamp(origin) || window.start < 0 || !(window.end > window.start) ||
		math.IsInf(window.end, 0) || origin+window.end >= float64(math.MaxInt64)/1e9 {
		return measurement, fmt.Errorf("%s has invalid receiver window or missing counter evidence", window.name)
	}
	start := int64(math.Round(origin*1e9)) + int64(math.Round(window.start*1e9))
	end := int64(math.Round(origin*1e9)) + int64(math.Round(window.end*1e9))
	// Before receiver initialization all counters are zero. After its final snapshot no coverage is invented.
	if end > trace.Ended {
		return measurement, fmt.Errorf("%s lacks complete receiver counter coverage", window.name)
	}
	for _, event := range trace.Events {
		if event.Began >= end {
			break
		}
		if event.Ended >= start {
			measurement.UpperBytes += event.Bytes
			if event.Began >= start && event.Ended < end {
				measurement.LowerBytes += event.Bytes
			}
		}
	}
	measurement.Covered = window.end - window.start
	measurement.LowerRate = float64(measurement.LowerBytes) * 8 / measurement.Covered
	measurement.UpperRate = float64(measurement.UpperBytes) * 8 / measurement.Covered
	measurement.Status = "pass"
	return measurement, nil
}

// hasPathFault identifies ordinary interruption, address-change, and route-failure scenarios.
func hasPathFault(scenario string) bool {
	return strings.HasSuffix(scenario, "-prohibit") || strings.HasSuffix(scenario, "-blackhole") ||
		strings.HasSuffix(scenario, "-stall") || strings.HasSuffix(scenario, "-outage") || strings.HasSuffix(scenario, "-roam")
}

// verifyProgress requires receiver delivery in the complete final second of each exercised direction.
func verifyProgress(scenario string, flow flowResult, duration float64) ([]throughputMeasurement, error) {
	var measurements []throughputMeasurement
	var failures []error
	for _, direction := range receiverDirections(scenario, &flow) {
		trace, err := receiverEvidence(direction.receiver, flow.Started)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s direction: %w", direction.name, err))
			continue
		}
		measurement, err := measureWindow(trace, flow.Started, throughputWindow{
			name:  "final progress",
			start: duration - 1,
			end:   duration,
		})
		measurement.Direction = direction.name
		if err == nil && measurement.LowerBytes == 0 {
			measurement.Status = "no-progress"
			err = fmt.Errorf("no receiver progress in the final second after path recovery")
			if measurement.UpperBytes > 0 {
				measurement.Status = "inconclusive"
				err = fmt.Errorf("receiver counter bounds do not establish progress in the final second")
			}
		}
		measurements = append(measurements, measurement)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s direction: %w", direction.name, err))
		}
	}
	return measurements, errors.Join(failures...)
}

// readTimestamp reads an observed data-flow or fault event on the shared Linux boot clock.
func readTimestamp(path string) (float64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	at, err := strconv.ParseFloat(strings.TrimSpace(string(data)), 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	if !validTimestamp(at) {
		return 0, fmt.Errorf("%s: invalid event timestamp", filepath.Base(path))
	}
	return at, nil
}

// validTimestamp identifies a finite, positive observation on the Linux boot clock.
func validTimestamp(at float64) bool {
	return at > 0 && !math.IsNaN(at) && !math.IsInf(at, 0)
}

// verifyFaultTimes requires both fault events to follow the actual client data-flow start within one second.
func verifyFaultTimes(directory string, started float64, prefix string, dropped, recovered float64) error {
	if !validTimestamp(started) {
		return fmt.Errorf("missing flow timestamp for %s fault", prefix)
	}
	var failures []error
	var observed [2]float64
	for index, event := range []struct {
		name string
		want float64
	}{
		{name: "dropped", want: dropped},
		{name: "recovered", want: recovered},
	} {
		name := prefix + "-" + event.name + ".txt"
		at, err := readTimestamp(filepath.Join(directory, name))
		if err != nil {
			failures = append(failures, err)
		} else if math.Abs(at-started-event.want) > 1 {
			failures = append(failures, fmt.Errorf("%s changed at %.6f seconds, expected %.0f +/- 1",
				name, at-started, event.want))
		}
		observed[index] = at
	}
	if len(failures) == 0 {
		duration := observed[1] - observed[0]
		if duration < 0 || math.Abs(duration-(recovered-dropped)) > 1 {
			failures = append(failures, fmt.Errorf("%s fault lasted %.6f seconds, expected %.0f +/- 1",
				prefix, duration, recovered-dropped))
		}
	}
	return errors.Join(failures...)
}

// qdiscStats holds one queue's settings and cumulative counters from tc -s.
type qdiscStats struct {
	settings string
	bytes    uint64
	drops    uint64
}

// parseQdiscStats matches the expected queue identity and normalizes spaces for whole-setting comparisons.
func parseQdiscStats(data []byte, pattern *regexp.Regexp) (qdiscStats, error) {
	match := pattern.FindSubmatch(data)
	if match == nil {
		return qdiscStats{}, errors.New("missing queue or counters")
	}
	bytes, err := strconv.ParseUint(string(match[2]), 10, 64)
	if err != nil {
		return qdiscStats{}, err
	}
	drops, err := strconv.ParseUint(string(match[3]), 10, 64)
	if err != nil {
		return qdiscStats{}, err
	}
	settings := " " + strings.Join(strings.Fields(string(match[1])), " ") + " "
	return qdiscStats{settings: settings, bytes: bytes, drops: drops}, nil
}

// verifyAsymmetricStallQdiscs checks both shaped paths in each direction and requires drops on the client's fast path.
func verifyAsymmetricStallQdiscs(directory string) error {
	var initialDrops uint64
	for _, snapshot := range []struct{ role, phase string }{
		{"client", "initial"},
		{"client", "stalled"},
		{"client", "before-recovery"},
		{"client", "final"},
		{"server", "initial"},
		{"server", "final"},
	} {
		name := snapshot.role + "-qdisc-" + snapshot.phase + ".txt"
		data, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			return err
		}
		fast, err := parseQdiscStats(data, firstChildQdiscPattern)
		if err != nil {
			return fmt.Errorf("%s fast path: %w", name, err)
		}
		slow, err := parseQdiscStats(data, secondChildQdiscPattern)
		if err != nil {
			return fmt.Errorf("%s slow path: %w", name, err)
		}
		if snapshot.phase == "final" && (fast.bytes == 0 || slow.bytes == 0) {
			return fmt.Errorf("%s must show shaped traffic on both paths", name)
		}
		if !strings.Contains(slow.settings, " limit 1000 ") || !strings.Contains(slow.settings, " delay 150ms ") ||
			!strings.Contains(slow.settings, " rate 20Mbit ") || strings.Contains(slow.settings, " loss ") {
			return fmt.Errorf("%s altered the slow path", name)
		}
		if snapshot.phase == "initial" || snapshot.phase == "final" {
			if !strings.Contains(fast.settings, " limit 1000 ") || !strings.Contains(fast.settings, " delay 5ms ") ||
				!strings.Contains(fast.settings, " rate 100Mbit ") || strings.Contains(fast.settings, " loss ") {
				return fmt.Errorf("%s lacks the healthy fast path", name)
			}
			continue
		}
		if !strings.Contains(fast.settings, " loss 100% ") {
			return fmt.Errorf("%s lacks the fast path stall", name)
		}
		// Count only drops between the two snapshots taken with the fault in force.
		if snapshot.phase == "stalled" {
			initialDrops = fast.drops
		} else if fast.drops <= initialDrops {
			return fmt.Errorf("%s records no additional fast path drops during the stall", name)
		}
	}
	return nil
}

// verifyRTTStepQdiscs verifies successful impairment changes without queue replacement, packet drops, or bypass.
func verifyRTTStepQdiscs(directory, role string) error {
	var previousBytes uint64
	for _, phase := range []struct{ name, delay string }{
		{name: "initial", delay: "5ms"},
		{name: "raised", delay: "600ms"},
		{name: "restored", delay: "5ms"},
		{name: "final", delay: "5ms"},
	} {
		name := role + "-qdisc-" + phase.name + ".txt"
		data, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			return err
		}
		queue, err := parseQdiscStats(data, rttStepQdiscPattern)
		if err != nil {
			return fmt.Errorf("%s root netem evidence: %w", name, err)
		}
		for _, setting := range []string{"limit 10000", "delay " + phase.delay, "rate 20Mbit"} {
			if !strings.Contains(queue.settings, " "+setting+" ") {
				return fmt.Errorf("%s lacks expected %s", name, setting)
			}
		}
		if queue.drops != 0 || phase.name != "initial" && queue.bytes <= previousBytes {
			return fmt.Errorf("%s records packet drops or no additional shaped traffic", name)
		}
		previousBytes = queue.bytes
	}
	return nil
}

// verifyCapacityChangeFault requires the prescribed fault timing and retained queues on both endpoints.
func verifyCapacityChangeFault(directory string, started float64) error {
	if !validTimestamp(started) {
		return fmt.Errorf("missing flow timestamp for capacity change")
	}
	for _, role := range []string{"client", "server"} {
		var changed [2]float64
		for index, change := range []struct {
			name string
			at   float64
		}{
			{name: "dropped", at: 5},
			{name: "restored", at: 12},
		} {
			name := role + "-rate-" + change.name + ".txt"
			at, err := readTimestamp(filepath.Join(directory, name))
			if err != nil {
				return err
			}
			changed[index] = at - started
			if math.Abs(changed[index]-change.at) > 1 {
				return fmt.Errorf("%s changed at %.6f seconds, expected %.0f +/- 1", name, changed[index], change.at)
			}
		}
		if changed[1]-changed[0] < 6 || changed[1]-changed[0] > 8 {
			return fmt.Errorf("%s capacity fault lasted %.6f seconds, expected approximately 7", role, changed[1]-changed[0])
		}
		if err := verifyCapacityChangeQdiscs(directory, role); err != nil {
			return err
		}
	}
	return nil
}

// verifyCapacityChangeQdiscs checks shaping, counter continuity, and loss-free queue recovery.
func verifyCapacityChangeQdiscs(directory, role string) error {
	var previous [2]qdiscStats
	for _, phase := range []struct{ name, rate, limit string }{
		{name: "initial", rate: "1Gbit", limit: "10000"},
		{name: "limited", rate: "32Kbit", limit: "8"},
		{name: "restored", rate: "1Gbit", limit: "10000"},
		{name: "final", rate: "1Gbit", limit: "10000"},
	} {
		name := role + "-qdisc-" + phase.name + ".txt"
		data, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			return err
		}
		for index, pattern := range capacityChangeQdiscPatterns {
			queue, err := parseQdiscStats(data, pattern)
			if err != nil {
				return fmt.Errorf("%s capacity queue %d evidence: %w", name, index, err)
			}
			settings := []string{"rate " + phase.rate}
			if index == 0 && phase.name == "limited" {
				settings = append(settings, "burst 4Kb", "lat 1s")
			}
			if index == 1 {
				settings = []string{"limit " + phase.limit}
				if phase.name == "limited" {
					settings = append(settings, "delay 100ms 20ms", "loss 0.2%")
				} else if strings.Contains(queue.settings, " delay ") || strings.Contains(queue.settings, " loss ") {
					return fmt.Errorf("%s retains delay or loss outside the fault", name)
				}
			}
			for _, setting := range settings {
				if !strings.Contains(queue.settings, " "+setting+" ") {
					return fmt.Errorf("%s lacks expected %s", name, setting)
				}
			}
			if queue.bytes < previous[index].bytes || queue.drops < previous[index].drops {
				return fmt.Errorf("%s resets capacity queue %d counters", name, index)
			}
			if (phase.name == "limited" || phase.name == "final") && queue.bytes == previous[index].bytes {
				return fmt.Errorf("%s records no additional shaped traffic in queue %d", name, index)
			}
			if phase.name == "initial" && queue.drops != 0 || phase.name == "final" && queue.drops != previous[index].drops {
				return fmt.Errorf("%s records packet drops outside the capacity fault in queue %d", name, index)
			}
			previous[index] = queue
		}
	}
	return nil
}

// verifyRecovery checks every exercised receiver against its own pre-fault delivery and the prescribed flow deadline.
func verifyRecovery(scenario string, flow flowResult) ([]throughputMeasurement, error) {
	duration := float64(scenarioWorkload(scenario).Duration)
	var minimumBaseline float64
	switch {
	case scenario == "tcp-asymmetric-stall-paced-bidir":
		minimumBaseline = 20e6
	case strings.Contains(scenario, "-capacity-change"):
		minimumBaseline = 5e6
	}
	var measurements []throughputMeasurement
	var failures []error
	for _, direction := range receiverDirections(scenario, &flow) {
		trace, err := receiverEvidence(direction.receiver, flow.Started)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s direction: %w", direction.name, err))
			continue
		}
		measured, err := measureThroughput(trace, flow.Started, []throughputWindow{
			{name: "baseline", start: 0, end: 4},
			{name: "recovered", start: duration - 5, end: duration},
		}, minimumBaseline)
		for index := range measured {
			measured[index].Direction = direction.name
		}
		measurements = append(measurements, measured...)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s direction: %w", direction.name, err))
		}
	}
	return measurements, errors.Join(failures...)
}

// verifyCarrier detects unexpected reconnects in scenarios that should retain one admitted carrier.
func verifyCarrier(directory, scenario string) error {
	if strings.HasPrefix(scenario, "tcp-asymmetric-stall") {
		_, err := parallelCarrierSockets(filepath.Join(directory, "client-tcp-sockets.txt"), true)
		return err
	}
	if strings.HasSuffix(scenario, "-stall") || strings.HasSuffix(scenario, "-outage") || strings.HasSuffix(scenario, "-roam") {
		return nil
	}
	if strings.HasPrefix(scenario, "tcp-multipath") || scenario == "tcp-mixed" || scenario == "tcp-asymmetric" {
		return verifyParallelCarriers(directory, scenario)
	}
	expected := 3
	if strings.HasPrefix(scenario, "native") || strings.HasPrefix(scenario, "forward") {
		expected = 2
	}
	if strings.HasSuffix(scenario, "-bidir") {
		expected++
	} else if scenario == "tcp-idle" {
		expected = 5
	}
	if strings.HasSuffix(scenario, "-udp") {
		expected--
	}
	opened, err := tcpActiveOpens(filepath.Join(directory, "client-after.txt"))
	if err != nil {
		return err
	}
	if opened != expected {
		return fmt.Errorf("initiated %d TCP connections, expected %d including iperf3 control and data", opened, expected)
	}
	return nil
}

// tcpActiveOpens reads the namespace counter for locally initiated TCP connections.
func tcpActiveOpens(path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(string(data)) {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "TcpActiveOpens" {
			return strconv.Atoi(fields[1])
		}
	}
	return 0, fmt.Errorf("missing TCP active-open counter")
}

// verifyParallelCarriers requires both configured lanes before and after a flow. Only capacity-change faults permit
// reconnection during these parallel-lane checks.
func verifyParallelCarriers(directory, scenario string) error {
	var sockets [2][]string
	for index, name := range []string{"client-tcp-sockets.txt", "client-tcp-sockets-after.txt"} {
		splitPorts := scenario == "tcp-mixed" || scenario == "tcp-asymmetric" ||
			strings.HasPrefix(scenario, "tcp-multipath-distinct-")
		var err error
		sockets[index], err = parallelCarrierSockets(filepath.Join(directory, name), splitPorts)
		if err != nil {
			return err
		}
	}
	if strings.HasPrefix(scenario, "tcp-multipath-capacity-change") {
		return nil
	}
	if !slices.Equal(sockets[0], sockets[1]) {
		return fmt.Errorf("carrier socket identities changed between snapshots")
	}
	before, err := tcpActiveOpens(filepath.Join(directory, "client-before.txt"))
	if err != nil {
		return err
	}
	after, err := tcpActiveOpens(filepath.Join(directory, "client-after.txt"))
	if err != nil {
		return err
	}
	expected := 2
	if strings.HasSuffix(scenario, "-bidir") {
		expected = 3
	}
	if after-before != expected {
		return fmt.Errorf("initiated %d TCP connections between counter snapshots, expected %d for iperf3 control and data",
			after-before, expected)
	}
	return nil
}

// parallelCarrierSockets returns sorted endpoint pairs after validating both configured lanes in one snapshot.
func parallelCarrierSockets(path string, splitPorts bool) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	primary, secondary := 0, 0
	var sockets []string
	for line := range strings.Lines(string(data)) {
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		if strings.HasSuffix(fields[3], ":51822") {
			primary++
		} else if strings.HasSuffix(fields[3], ":51823") {
			secondary++
		} else {
			continue
		}
		sockets = append(sockets, fields[2]+" "+fields[3])
	}
	if splitPorts && (primary != 1 || secondary != 1) || !splitPorts && (primary != 2 || secondary != 0) {
		return nil, fmt.Errorf("%s has %d primary and %d secondary carriers, expected two configured lanes",
			filepath.Base(path), primary, secondary)
	}
	slices.Sort(sockets)
	return sockets, nil
}

// verifyRouteExclusion confirms that the configured mark bypasses an otherwise capturing WireGuard route.
func verifyRouteExclusion(directory string) error {
	for _, route := range []struct{ name, device string }{
		{name: "unmarked-route.txt", device: "wgtest"},
		{name: "marked-route.txt", device: "eth0"},
	} {
		data, err := os.ReadFile(filepath.Join(directory, route.name))
		if err != nil {
			return err
		}
		fields := strings.Fields(string(data))
		device := ""
		for index := 0; index+1 < len(fields); index++ {
			if fields[index] == "dev" {
				device = fields[index+1]
				break
			}
		}
		if device != route.device {
			return fmt.Errorf("%s uses device %q, expected %q", route.name, device, route.device)
		}
	}
	return nil
}

// verifyRekey requires a fresh kernel handshake within the prescribed flow, excluding result collection.
func verifyRekey(directory string, duration int64) error {
	start, err := os.ReadFile(filepath.Join(directory, "flow-start.txt"))
	if err != nil {
		return err
	}
	started, err := strconv.ParseInt(strings.TrimSpace(string(start)), 10, 64)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(filepath.Join(directory, "client-handshake.txt"))
	if err != nil {
		return err
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return fmt.Errorf("expected one WireGuard peer handshake")
	}
	handshake, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return err
	}
	if started <= 0 || handshake < started || handshake-started < 110 || handshake-started > duration {
		return fmt.Errorf("no kernel rekey during the long-lived flow")
	}
	return nil
}
