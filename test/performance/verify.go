// Command verify compares each routed multipath flow with both standalone paths.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// flowWorkload identifies the forward TCP stream and any concurrent UDP probe traffic.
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
	Latency   bool   `json:"-"` // Derived from the separate UDP probe result.
}

// flowResult contains the completed receiver counters and inner TCP retransmissions.
type flowResult struct {
	Error string
	Start struct {
		Workload flowWorkload `json:"test_start"`
	}
	End struct {
		Received struct {
			Bytes         uint64
			BitsPerSecond float64 `json:"-"` // Derived from receiver bytes and seconds.
			Seconds       float64
		} `json:"sum_received"`
		Sent struct {
			Seconds     float64
			Retransmits uint64
		} `json:"sum_sent"`
	}
}

// latencyResult contains the optional independent UDP probe's accounting and RTT summary.
type latencyResult struct {
	Sent              uint64   `json:"sent"`
	Received          uint64   `json:"received"`
	Lost              *uint64  `json:"lost"`
	P50               *float64 `json:"p50_rtt_ms"`
	P95               *float64 `json:"p95_rtt_ms"`
	P99               *float64 `json:"p99_rtt_ms"`
	Maximum           *float64 `json:"max_rtt_ms"`
	RequestedSeconds  float64  `json:"requested_duration_seconds"`
	ActualSeconds     float64  `json:"actual_duration_seconds"`
	RequestedInterval float64  `json:"requested_interval_seconds"`
	ActualInterval    float64  `json:"actual_interval_seconds"`
	RequestedSize     int      `json:"requested_size_bytes"`
	Size              int      `json:"actual_size_bytes"`
	DrainSeconds      float64  `json:"drain_timeout_seconds"`
}

// droppedPattern extracts each qdisc's recorded packet drops.
var droppedPattern = regexp.MustCompile(`dropped ([0-9]+)`)

// shapedQueuePattern pairs each path's netem settings with its own traffic counter.
var shapedQueuePattern = regexp.MustCompile(`(?m)^qdisc netem (10|20): ([^\n]*)\n Sent ([0-9]+) bytes`)

// main checks topology evidence and requires combined median goodput to retain the best path's throughput.
func main() {
	if len(os.Args) < 3 || len(os.Args) > 4 {
		fmt.Fprintln(os.Stderr, "usage: verify RESULTS_DIRECTORY REPETITIONS [BASELINE_DIRECTORY]")
		os.Exit(2)
	}
	repetitions, err := strconv.Atoi(os.Args[2])
	if err != nil || repetitions <= 0 {
		fmt.Fprintln(os.Stderr, "repetitions must be positive")
		os.Exit(2)
	}
	err = verify(os.Args[1], repetitions)
	if len(os.Args) == 4 {
		err = errors.Join(err, compareBaseline(os.Args[1], os.Args[3], repetitions))
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// verify validates fresh flows and compares medians separately for each capacity profile.
func verify(root string, repetitions int) error {
	var result error
	for _, profile := range []string{"HighCapacity", "LowCapacity"} {
		result = errors.Join(result, verifyProfile(root, profile, repetitions))
	}
	return result
}

// verifyProfile checks one independent profile without concealing evidence from the other profile.
func verifyProfile(root, profile string, repetitions int) error {
	medians := make(map[string]float64)
	minimumCombined := math.Inf(1)
	minimumRepetition := 0
	var workload flowWorkload
	var evidenceErrors error
	for _, path := range []string{"Low", "High", "Both"} {
		var rates []float64
		for repetition := 1; repetition <= repetitions; repetition++ {
			directory := filepath.Join(root, fmt.Sprintf("%s-%d-%s", profile, repetition, path))
			flow, err := readFlow(directory)
			if err != nil {
				evidenceErrors = errors.Join(evidenceErrors, err)
				continue
			}
			if workload.Duration == 0 {
				workload = flow.Start.Workload
			} else if flow.Start.Workload != workload {
				evidenceErrors = errors.Join(evidenceErrors, fmt.Errorf(
					"%s: different flow workload: %+v, want %+v", directory, flow.Start.Workload, workload))
				continue
			}
			rate := flow.End.Received.BitsPerSecond
			if err := verifyEvidence(directory, profile, path, flow.End.Received.Bytes, false); err != nil {
				evidenceErrors = errors.Join(evidenceErrors, fmt.Errorf("%s: %w", directory, err))
				continue
			}
			fmt.Printf("%s repetition=%d path=%s goodput=%.3f Mbit/s retransmits=%d\n",
				profile, repetition, path, rate/1e6, flow.End.Sent.Retransmits)
			rates = append(rates, rate)
			if path == "Both" && rate < minimumCombined {
				minimumCombined, minimumRepetition = rate, repetition
			}
		}
		if len(rates) == repetitions {
			medians[path] = median(rates)
		}
	}
	if evidenceErrors != nil {
		return evidenceErrors
	}
	best := max(medians["Low"], medians["High"])
	fmt.Printf("%s combined/best=%.3f minimum/best=%.3f minimum-repetition=%d minimum=%.3f best=%.3f Mbit/s\n",
		profile, medians["Both"]/best, minimumCombined/best, minimumRepetition, minimumCombined/1e6, best/1e6)
	var result error
	if medians["Both"] < 0.85*best {
		result = fmt.Errorf("%s: combined goodput retains less than 85 percent of the best standalone path", profile)
	}
	if minimumCombined < 0.85*best {
		result = errors.Join(result, fmt.Errorf(
			"%s: a combined flow retains less than 85 percent of the best standalone median (repetition %d, ratio %.6f)",
			profile, minimumRepetition, minimumCombined/best))
	}
	return result
}

// verifyEvidence rejects carrier churn, router bypass, and unexpected drops in a healthy comparison.
func verifyEvidence(directory, profile, path string, minimumBytes uint64, allowDrops bool) error {
	if failure, err := os.ReadFile(filepath.Join(directory, "harness-error.txt")); err == nil {
		return fmt.Errorf("test harness: %s", strings.TrimSpace(string(failure)))
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	status, err := os.ReadFile(filepath.Join(directory, "client-exit.txt"))
	if err != nil {
		return err
	}
	if code := strings.TrimSpace(string(status)); code != "0" {
		return fmt.Errorf("client-exit.txt: expected exit status 0, got %q", code)
	}
	var sockets [2][]string
	for index, name := range []string{"client-tcp-sockets.txt", "client-tcp-sockets-after.txt"} {
		encoded, err := os.ReadFile(filepath.Join(directory, name))
		if err != nil {
			return err
		}
		var low, high int
		for _, line := range strings.Split(string(encoded), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 4 {
				continue
			}
			if strings.HasSuffix(fields[3], ":51822") {
				low++
				sockets[index] = append(sockets[index], fields[2]+" "+fields[3])
			}
			if strings.HasSuffix(fields[3], ":51823") {
				high++
				sockets[index] = append(sockets[index], fields[2]+" "+fields[3])
			}
		}
		wantLow, wantHigh := 1, 1
		if path == "Low" {
			wantHigh = 0
		}
		if path == "High" {
			wantLow = 0
		}
		if low != wantLow || high != wantHigh {
			return fmt.Errorf("%s: carrier counts %d/%d, want %d/%d", name, low, high, wantLow, wantHigh)
		}
		slices.Sort(sockets[index])
	}
	if !slices.Equal(sockets[0], sockets[1]) {
		return fmt.Errorf("carrier socket identities changed between snapshots")
	}
	encoded, err := os.ReadFile(filepath.Join(directory, "router-qdisc.txt"))
	if err != nil {
		return err
	}
	matches := droppedPattern.FindAllSubmatch(encoded, -1)
	if len(matches) < 3 {
		return fmt.Errorf("missing router qdisc counters")
	}
	for _, match := range matches {
		if !allowDrops && string(match[1]) != "0" {
			return fmt.Errorf("router dropped %s packets", match[1])
		}
	}
	if err := verifyShaping(string(encoded), profile, path, minimumBytes); err != nil {
		return err
	}
	before, err := tcpActiveOpens(filepath.Join(directory, "client-before.txt"))
	if err != nil {
		return err
	}
	after, err := tcpActiveOpens(filepath.Join(directory, "client-after.txt"))
	if err != nil {
		return err
	}
	if after < before || after-before != 2 {
		return fmt.Errorf("unexpected TCP active opens between snapshots: before %d, after %d", before, after)
	}
	return nil
}

// verifyShaping checks the configured queues and credits only selected paths for inner flow delivery.
func verifyShaping(snapshot, profile, path string, minimumBytes uint64) error {
	lowRate, highRate := "10Mbit", "100Mbit"
	if profile == "LowCapacity" {
		lowRate, highRate = highRate, lowRate
	}
	queues := shapedQueuePattern.FindAllStringSubmatch(snapshot, -1)
	if len(queues) != 2 || queues[0][1] == queues[1][1] {
		return fmt.Errorf("missing traffic counters for the two router path qdiscs")
	}
	for _, queue := range queues {
		parent, delay, rate, selected := "1:1", "5ms", lowRate, path != "High"
		if queue[1] == "20" {
			parent, delay, rate, selected = "1:2", "150ms", highRate, path != "Low"
		}
		settings := " " + queue[2] + " "
		for _, want := range []string{"parent " + parent, "limit 8192", "delay " + delay, "rate " + rate} {
			if !strings.Contains(settings, " "+want+" ") {
				return fmt.Errorf("router qdisc %s lacks expected %s", queue[1], want)
			}
		}
		// Background traffic can traverse the default band even when the carrier uses the other band.
		if !selected {
			continue
		}
		bytes, err := strconv.ParseUint(queue[3], 10, 64)
		if err != nil {
			return err
		}
		if bytes == 0 {
			return fmt.Errorf("missing traffic through selected router qdisc %s", queue[1])
		}
		minimumBytes -= min(bytes, minimumBytes)
	}
	if minimumBytes > 0 {
		return fmt.Errorf("router shaped fewer bytes than the completed inner flow")
	}
	return nil
}

// verifyLatency reports whether a concurrent probe ran and checks its accounting against the TCP flow.
func verifyLatency(directory string, duration int) (bool, error) {
	encoded, err := os.ReadFile(filepath.Join(directory, "latency.json"))
	if os.IsNotExist(err) {
		// Either endpoint's log establishes that a probe result was expected.
		for _, name := range []string{"latency-client.log", "latency-server.log"} {
			if _, logErr := os.Stat(filepath.Join(directory, name)); !os.IsNotExist(logErr) {
				return false, err
			}
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var measured latencyResult
	if err := json.Unmarshal(encoded, &measured); err != nil {
		return false, fmt.Errorf("invalid latency result: %w", err)
	}
	const probesPerSecond = 100
	if duration > 10000 || measured.RequestedSeconds != float64(duration) || measured.RequestedInterval != 1.0/probesPerSecond ||
		measured.RequestedSize != 64 || measured.Size != measured.RequestedSize || measured.DrainSeconds != 2 {
		return false, fmt.Errorf("latency workload does not match the %d-second flow and probe settings", duration)
	}
	// Timer delays can reduce the number sent. The mean interval spans the first through the last send.
	if measured.Sent < 2 || measured.Sent > uint64(duration)*probesPerSecond ||
		measured.Received == 0 || measured.Received > measured.Sent ||
		measured.Lost == nil || *measured.Lost != measured.Sent-measured.Received ||
		measured.ActualSeconds < measured.RequestedSeconds-1 || measured.ActualInterval <= 0 ||
		measured.ActualInterval*float64(measured.Sent-1) > measured.ActualSeconds {
		return false, fmt.Errorf("incomplete latency accounting")
	}
	previous := 0.0
	for _, value := range []*float64{measured.P50, measured.P95, measured.P99, measured.Maximum} {
		if value == nil || *value < previous || *value > (measured.ActualSeconds+measured.DrainSeconds)*1000 {
			return false, fmt.Errorf("invalid latency quantiles")
		}
		previous = *value
	}
	fmt.Printf("%s latency sent=%d received=%d lost=%d p50=%.3f p95=%.3f p99=%.3f max=%.3f ms\n",
		directory, measured.Sent, measured.Received, *measured.Lost, *measured.P50, *measured.P95, *measured.P99, *measured.Maximum)
	return true, nil
}

// readFlow checks the requested workload and completion before deriving receiver goodput.
func readFlow(directory string) (flowResult, error) {
	var flow flowResult
	encoded, err := os.ReadFile(filepath.Join(directory, "flow.json"))
	if err != nil {
		return flow, err
	}
	if err := json.Unmarshal(encoded, &flow); err != nil {
		return flow, fmt.Errorf("%s: %w", directory, err)
	}
	if flow.Error != "" {
		return flow, fmt.Errorf("%s: incomplete flow: %s", directory, flow.Error)
	}
	workload := flow.Start.Workload
	if workload.Protocol != "TCP" || workload.Streams != 1 || workload.BlockSize <= 0 ||
		workload.Duration < 20 || workload.Duration > 86400 || workload.Omit != 0 || workload.Reverse != 0 ||
		workload.Bidir != 0 || workload.Bytes != 0 || workload.Blocks != 0 || workload.Bitrate != 0 || workload.Pacing != 0 {
		return flow, fmt.Errorf("%s: unsupported flow workload: %+v", directory, workload)
	}
	// Retain the one-second completion allowance for every requested duration.
	minimumSeconds := float64(workload.Duration) - 1
	if flow.End.Sent.Seconds < minimumSeconds ||
		flow.End.Received.Seconds < minimumSeconds || flow.End.Received.Bytes == 0 {
		return flow, fmt.Errorf("%s: incomplete flow", directory)
	}
	flow.End.Received.BitsPerSecond = float64(flow.End.Received.Bytes) * 8 / flow.End.Received.Seconds
	flow.Start.Workload.Latency, err = verifyLatency(directory, workload.Duration)
	if err != nil {
		return flow, fmt.Errorf("%s: %w", directory, err)
	}
	return flow, nil
}

// median sorts a nonempty measured-rate vector and returns its middle value.
func median(rates []float64) float64 {
	slices.Sort(rates)
	middle := rates[len(rates)/2]
	if len(rates)%2 == 0 {
		middle = (middle + rates[len(rates)/2-1]) / 2
	}
	return middle
}

// compareBaseline rejects regressions concealed by comparing only paths within the candidate.
func compareBaseline(candidate, baseline string, repetitions int) error {
	var result error
	for _, profile := range []string{"HighCapacity", "LowCapacity"} {
		for _, path := range []string{"Low", "High", "Both"} {
			result = errors.Join(result, comparePathBaseline(candidate, baseline, profile, path, repetitions))
		}
	}
	return result
}

// comparePathBaseline validates and compares one path independently of other path failures.
func comparePathBaseline(candidate, baseline, profile, path string, repetitions int) error {
	var rates [2][]float64
	var workload flowWorkload
	var evidenceErrors error
	for index, root := range []string{candidate, baseline} {
		for repetition := 1; repetition <= repetitions; repetition++ {
			directory := filepath.Join(root, fmt.Sprintf("%s-%d-%s", profile, repetition, path))
			flow, err := readFlow(directory)
			if err != nil {
				evidenceErrors = errors.Join(evidenceErrors, err)
				continue
			}
			if workload.Duration == 0 {
				workload = flow.Start.Workload
			} else if flow.Start.Workload != workload {
				evidenceErrors = errors.Join(evidenceErrors, fmt.Errorf(
					"%s: different flow workload: %+v, want %+v", directory, flow.Start.Workload, workload))
				continue
			}
			if err := verifyEvidence(directory, profile, path, flow.End.Received.Bytes, index == 1); err != nil {
				evidenceErrors = errors.Join(evidenceErrors, fmt.Errorf("%s: %w", directory, err))
				continue
			}
			rates[index] = append(rates[index], flow.End.Received.BitsPerSecond)
		}
	}
	if evidenceErrors != nil {
		return evidenceErrors
	}
	current, previous := median(rates[0]), median(rates[1])
	fmt.Printf("%s path=%s candidate/baseline=%.3f\n", profile, path, current/previous)
	if current < 0.85*previous {
		return fmt.Errorf("%s path=%s: candidate retains less than 85 percent of baseline median", profile, path)
	}
	return nil
}

// tcpActiveOpens reads the namespace counter for locally initiated TCP connections.
func tcpActiveOpens(path string) (uint64, error) {
	encoded, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(string(encoded)) {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "TcpActiveOpens" {
			return strconv.ParseUint(fields[1], 10, 64)
		}
	}
	return 0, fmt.Errorf("missing TCP active-open counter")
}
