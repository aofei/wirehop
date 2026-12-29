# Kernel WireGuard integration tests

These tests exercise actual Linux WireGuard interfaces and iperf3 TCP and UDP traffic through the command-line binary.
They require Docker with a Linux kernel supporting WireGuard, plus Go for the result verifier. The containers receive
`NET_ADMIN` inside a disposable internal Docker network. Host interfaces, routes, WireGuard configuration, and sysctls
are not changed. The scripts remove their containers and network on exit and retain the result directory for review.

Both endpoint containers reserve ports 51820 through 51823 with `net.ipv4.ip_local_reserved_ports` at creation. This
keeps automatic allocation, including Docker's embedded DNS sockets, from taking the WireGuard, local relay, or carrier
ports. It also prevents ephemeral source ports from matching the traffic filter for the other carrier. The setting
applies only to the endpoint network namespaces.

Result files are readable by the host verifier and artifact uploader even when containers run as root. Private keys stay
under the container's temporary directory with restricted permissions.

## Build and run

Build the tool image and a Linux binary matching the Docker engine's architecture:

```sh
docker build -f test/integration/Dockerfile -t wirehop-integration .
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o /tmp/wirehop-linux ./cmd/wirehop
sh test/integration/run.sh /tmp/wirehop-linux /tmp/wirehop-kernel-results
```

Use `GOARCH=amd64` for an x86-64 engine. The results directory must not already exist. To reuse an equivalent tool
image, set `WIREHOP_TEST_IMAGE`. It must provide `sh`, `ip`, `wg`, `tc`, `nstat`, `openssl`, `timeout`, iperf3 with JSON
streaming that retains positive-duration zero-delivery intervals and uses each direction's own interval timing, a
60-second control-read budget, a producer-recorded `started_boottime` measurement origin, conserved interval counters,
and the receiver counter tracing described below, plus the `wirehop-test-flow` collector built from this repository. The
provided image builds iperf3 3.18 from a checksum-pinned source archive and identifies its adaptations as
`3.18-wirehop-test`. It also pins the Go builder and Debian base image digests. Tool versions and the resulting image
identity are retained with each run.

Select a subset by passing case names:

```sh
sh test/integration/run.sh /tmp/wirehop-linux /tmp/wirehop-kernel-smoke tcp-latency tcp-loss tcp-stall
```

Repeat a fixed executable with native controls and fresh endpoints:

```sh
WIREHOP_TEST_REPETITIONS=3 sh test/integration/run.sh /tmp/wirehop-linux /tmp/wirehop-recovery-results \
  native-rtt-step-bidir tcp-rtt-step-bidir tcp-multipath-rtt-step-bidir native-slow32 tcp-multipath-distinct-slow32
```

`WIREHOP_TEST_REPETITIONS` defaults to one and accepts positive decimal integers without leading zeros. Repeated runs
use `repetition-N/CASE` directories. Every repetition must pass. Results are not discarded when a later repetition
passes. Three runs provide regression evidence, not an estimate of the runner's false-positive probability.

## Scenarios

The default matrix includes native WireGuard, forward, all four carrier schemes, two TCP lanes, 1.2-second RTT, 0.5%
loss with delay and jitter, four-second and twelve-second one-way outages, client address replacement, 32, 64, and 128
kbit/s carrier links, bidirectional TCP, an idle interval followed by a new burst, and TCP flows spanning a kernel
WireGuard rekey. Each scenario uses fresh endpoints.

Ordinary cases run for 20 seconds. Capacity-change, twelve-second outage, and address-replacement cases run for 40
seconds and require transfer progress after recovery. Address replacement changes the container's carrier-facing
address, forcing recovery from an obsolete TCP connection. RTT changes use 60-second flows, and rekey cases run for 140
seconds.

Ordinary interruption, address-change, and route-failure checks require positive receiver delivery during the complete
final second of the prescribed flow. They use the same receiver counter evidence and coverage validation as recovery
gates. Sender buffering cannot satisfy this check. A final partial reporting interval with zero bytes does not conceal
delivery earlier in that same final second. These progress checks have no baseline fraction or percentage threshold.

### Address families, routes, and UDP

The `tcp-ipv6`, `wss-ipv6`, and `forward-ipv6` cases use IPv6 carrier or forwarding destinations and IPv6 local UDP
listeners. Their Docker network enables IPv6 explicitly. `tcp-inner-ipv6` carries IPv6 TCP through WireGuard, while
`tcp-mixed` keeps TCP and WSS lanes in one session. `tcp-fwmark` and `forward-fwmark` install a policy route that sends
unmarked traffic into WireGuard. The marked relay traffic must bypass it and complete the transfer. Results retain both
route lookups so a non-capturing route cannot accidentally make the exclusion test pass.

The `forward-prohibit`, `forward-blackhole`, `tcp-prohibit`, and `tcp-blackhole` cases install a rejecting route for one
second during an active TCP transfer. Forward cases change the forwarder's target route. TCP cases change the server's
target route. The transfer must resume after the route is restored, and relay cases must retain their original carrier.

The `native-udp`, `forward-udp`, `tcp-udp`, and `wss-udp` cases send 1200-byte UDP datagrams at 20 Mbit/s inside
WireGuard. The receiver must get at least 95% of the 50,000,000 bytes scheduled over 20 seconds and at least 95% of the
bytes actually sent. A receiver count above the sender's count also fails the test. Iperf3 uses one TCP control
connection in UDP mode.

### Low-rate links

The rate-limited cases add 100 ms one-way delay, 20 ms jitter, and 0.2% loss with an eight-packet netem queue. They test
continued connectivity at low capacity, not comparative mobile throughput or battery consumption.

These cases use 16 KiB application blocks. A default 128 KiB block exceeds the entire 80,000-byte payload budget of a
20-second flow at 32 kbit/s, even before protocol overhead and loss. Iperf3 3.18 updates its TCP byte counters only
after a block read or write returns. An unfinished block can therefore produce a zero-byte result despite kernel TCP
delivery. Smaller blocks make useful delivery observable within the prescribed flow without changing the bottleneck,
fault settings, or carrier stability assertions.

Configured random loss and queue overflow are separate. Overflow can substantially increase loss and create receive gaps
beyond the carrier's liveness budget. Inner TCP can also remain in retransmission backoff while the carriers stay
connected. Inspect the saved queue counters, socket identities, and endpoint logs when a run fails.

The `tcp-multipath-slow32`, `tcp-multipath-slow64`, and `tcp-multipath-slow128` cases keep two TCP lanes behind the same
32, 64, or 128 kbit/s endpoint-egress bottleneck. Both carriers must remain connected without additional connection
attempts between snapshots. These cases check that provisional capacity estimates do not cause healthy low-rate
generations to be repeatedly abandoned.

The `tcp-multipath-distinct-slow32`, `tcp-multipath-distinct-slow64`, and `tcp-multipath-distinct-slow128` cases use
distinct TCP destination ports behind those same shared low-rate bottlenecks. This enables capacity discovery and checks
that its padding neither prevents completed useful transfers nor causes extra carrier connections. Both distinct
carriers must remain connected before and after each flow.

The `native-slow32` case applies the same low-rate workload and impairments directly to native WireGuard. It provides a
control for TCP recovery, byte-accounting granularity, and iperf3 result exchange under this bottleneck.

### Asymmetric paths and capacity changes

The `tcp-asymmetric` case uses distinct TCP path groups with 5 ms one-way delay at 100 Mbit/s and 150 ms one-way delay
at 20 Mbit/s. `tcp-asymmetric-stall` interrupts client egress on the faster path from second 5 to second 9. Its
`-reverse` and `-bidir` variants exercise the opposite direction and simultaneous bidirectional traffic. Queue snapshots
must show both configured paths before and after the stall and traffic on both paths at each endpoint. During the stall,
the client's fast path must show 100 percent loss and an increasing drop counter, with unchanged shaping on the slow
path. During the final five seconds of the 20-second flow, each receiver must deliver at least 25 percent of its
throughput over the first four seconds. These checks allow interruptions during the stall.

The `tcp-multipath-capacity-change` case offers 20 Mbit/s with 16 KiB application writes. Both endpoint links have a 1
Gbit/s ceiling, drop to 32 kbit/s five seconds into the flow, and return to 1 Gbit/s seven seconds later. The TBF and
netem queues remain installed across both changes, so restoring capacity does not discard their pending packets. The
netem limit is 10000 packets outside the fault and eight packets during it. This allows queued retransmissions and
catch-up traffic to drain without adding queue overflow after restoration. Each exercised direction must deliver at
least 5 Mbit/s before the fault and recover at least 25 percent of its own pre-fault receiver throughput during the
final five seconds. The verifier checks both endpoints' rate-change timestamps, each phase's queue settings, cumulative
counter continuity, and the absence of new queue drops after restoration. Both same-group lanes must be connected before
and after the flow. Reconnection is permitted during this injected fault because previously measured capacity and
accumulated TCP backlog can make the old generation unusable. Healthy low-rate startup cases retain their stricter
no-reconnection check. The capacity-change case's `-reverse` and `-bidir` variants apply the same fault to
opposite-direction and simultaneous bidirectional traffic. Each exercised direction must meet the recovery threshold
using its own pre-fault rate.

The `native-capacity-change`, `native-capacity-change-reverse`, and `native-capacity-change-bidir` cases apply the same
offered load, fault, and recovery threshold directly to native WireGuard. An unrestricted pre-fault workload can fill a
large native TCP congestion window before the 32 kbit/s queue drops hundreds of packets. Retransmission timers can then
postpone useful recovery beyond a 40-second flow even after capacity returns. The controlled offered load and smaller
application writes bound the workload independently of runner speed. Preserving the queues also avoids an additional
packet purge when the fault ends. Recovery must occur within the 40-second flow. Both directions use receiver counters,
so buffered sender writes cannot satisfy the recovery check. These cases automatically retain TCP timer, socket, and
qdisc samples throughout the flow, plus queue counters immediately before and after restoring capacity. The native
controls help distinguish inner TCP recovery limits from relay-specific regressions.

### RTT changes

The `native-rtt-step`, `tcp-rtt-step`, and `tcp-multipath-rtt-step` cases keep a 20 Mbit/s bottleneck throughout a
60-second transfer. Both endpoint delays rise from 5 to 600 milliseconds after ten seconds and return to 5 milliseconds
thirty seconds later. The multipath case uses two lanes in one path group. The `-reverse` and `-bidir` variants exercise
the reverse direction and simultaneous bidirectional traffic. Every phase must exercise the configured queue without
drops, and the carrier connections must remain unchanged.

Each receiver must deliver at least 5 Mbit/s during the baseline and at least 25 percent of its own baseline in each
subsequent window. The nominal windows in seconds are [2, 8), [28, 38), and [50, 58). Both endpoints record their actual
change times. The baseline ends two seconds before the first increase. The high-delay window starts 18 seconds after the
later increase and ends two seconds before the first restoration. The restored window starts ten seconds after the later
restoration and ends at second 58.

### Paced controls

To compare recovery at a lower offered rate, select one or more paced controls by name. The default matrix and CI omit
these cases.

```sh
sh test/integration/run.sh /tmp/wirehop-linux /tmp/wirehop-paced-results \
  native-rtt-step-paced-bidir tcp-rtt-step-paced-bidir tcp-multipath-rtt-step-paced-bidir \
  tcp-asymmetric-stall-paced-bidir
```

The controls use the same TCP streams, 128 KiB application blocks, faults, and recovery windows as their unconstrained
bidirectional counterparts. RTT controls target 10 Mbit/s per direction on the 20 Mbit/s link. The asymmetric control
targets 40 Mbit/s per direction, above the slower path's capacity and below the faster path's capacity. It requires a
baseline of at least 20 Mbit/s in each direction. Receivers can exceed these sender targets in individual windows as a
stream catches up after an interruption. Each selected case must pass independently.

## Measurement timing

The collector reads flushed iperf3 JSON events. Recovery checks use 200 ms reporting intervals, while ordinary cases
retain one-second intervals. The test build makes iperf3 use Linux `CLOCK_BOOTTIME` for its measurement clock and emits
the same timestamp used to initialize its interval origin in the `start` event. The collector uses this producer value
for scheduling and verification, independently of the control-connection wall-clock timestamp and event delivery time.
Missing, nonpositive, or future producer timestamps are rejected. Warmup omission is not used by these workloads and is
rejected because it resets the interval origin after the start event.

Successful saved results must retain the original producer origin in their `start` metadata and match it at the result
root. The verifier rejects missing or inconsistent provenance instead of treating an old collector receipt time as a
producer timestamp. Results from producers that failed before initialization retain their original failure message.

For fault scenarios, both endpoints retain their own measurement start, complete endpoint result, and event trace.
`flow.json` contains the client result and `server-flow.json` contains the server result for every fault scenario. Fault
tasks wait for the producer's start marker and use boot-clock deadlines. Their markers record completion of the actual
network changes. The traces separately retain event receipt times, so collector scheduling delays remain observable.
Delayed delivery does not move the measurement origin. A missed injection deadline fails timing validation.
`CLOCK_BOOTTIME` includes system suspend. The wall-clock `flow-start.txt` marker is derived from the producer origin and
the current wall clock, with whole-second precision, and is used only for kernel rekey validation.

### Iperf3 test build

Iperf3's control protocol is another constraint at very low rates. Stock
[3.18 control reads](https://github.com/esnet/iperf/blob/3.18/src/net.c#L352) use a ten-second readiness timeout,
whereas [3.12 control reads](https://github.com/esnet/iperf/blob/3.12/src/net.c#L349) did not impose this timeout. A
result-exchange failure is still a failed experiment even if some payload arrived. The test build uses 60 seconds for
both control-read budgets, matching the harness's result-collection allowance. The outer flow timeout bounds the whole
experiment. Retain the version and control errors when assessing low-rate failures.

The test build retains every positive-duration interval in the JSON stream, including short final intervals with zero
delivery. It also takes each direction's sum timing from a stream in that direction. Stock 3.18 uses the first stream
for both bidirectional sums, despite collecting each stream's statistics at different times.

The kernel matrix starts only after these tool checks pass in CI.

- A delayed-cookie test observes the server waiting for the final byte after consuming a partial cookie. It exercises
  the extended control-read budget
- Pausing either collector for three seconds must leave the producer origin and fault deadline intact
- Interval checks require coverage through the local measurement end and compare each direction's sum with its stream at
  both endpoints in forward, reverse, and bidirectional transfers
- A receive-accounting test delays reporter `TCP_INFO` calls while data workers continue, then checks interval, final,
  and event totals in all three transfer modes. Only receiving endpoints may produce local receiver totals and traces.
  The delay interposer runs only in this fixture

## Receiver accounting

Recovery throughput gates select the receiving endpoint in each direction. All window boundaries use the client's
producer-recorded measurement origin, matching fault scheduling and the prescribed flow deadline. Counter updates use
absolute `CLOCK_BOOTTIME` nanoseconds. Sharing a boot clock does not mean that both endpoints initialize their
measurements simultaneously. A control-message or scheduling delay must not move the receiving endpoint's final window
earlier or later in the experiment.

If the receiver initializes later, delivery before its producer origin is known to be zero because iperf3 initializes
its counters before starting the data workers. The initial baseline includes actual startup delays within its prescribed
client-time window. A window extending beyond the receiver's final snapshot is incomplete and fails.

The test-only iperf3 patch brackets every receiving TCP counter update with two boot-clock reads. It stores at most
1,048,576 records per receiving stream in 24 MiB allocated before the producer origin, then writes
`client-receiver-*.jsonl` or `server-receiver-*.jsonl` after traffic. These records measure completed application-read
accounting. They retain the workload's block size and cannot reconstruct individual packet arrival or bytes in an
unfinished read. The receive helper can combine several socket reads into one configured block before updating the
counter. Matching completed-counter totals does not establish how many bytes an unfinished block held at cancellation.
Recording does not write files in the data path. Unmonitored cases leave tracing disabled.

For each half-open window, definitely contained updates determine the lower byte bound. Updates whose timing could
overlap the window determine the upper bound. The denominator remains the full prescribed duration. The recovery ratio
range is `[phase_lower / baseline_upper, phase_upper / baseline_lower]`. A case passes only if its lower bound reaches
25 percent. An upper bound below 25 percent fails throughput. Bounds straddling the threshold fail as inconclusive
measurement evidence. Final progress likewise requires definite delivery inside its window. Missing, malformed,
overflowed, nonmonotonic, or truncated traces fail without an interval-estimate fallback. Complete records with no
updates in a window establish zero delivery.

The producer captures and resets interval counters atomically and joins data workers before final statistics. Worker
cancellation cannot split TCP counter bookkeeping. The verifier requires the event sum, interval sum, header total, and
local receiver's final total to agree. For bidirectional results the summary's `sender` flag identifies the local
receiver. The ordinary client `sum_received` can describe its peer and must not substitute for the reverse receiver.
Origin comparisons allow one serialized microsecond of timestamp rounding. Ratio comparisons allow normalized float64
roundoff of `1e-12`. Every recovery window is evaluated independently. A later recovery cannot compensate for an earlier
miss. The 25 percent threshold detects substantial recovery and is not a statistical calibration of GitHub-hosted runner
performance.

## Verification and results

Each verified case writes `verification.json` and prints every measured direction and phase, including failures. The
report contains window boundaries, covered time, receiver byte and bitrate bounds, baseline fraction bounds when
defined, and status. `no-progress` identifies a window with no possible delivery, while `below-threshold` records an
insufficient positive upper bound. Independent throughput and carrier assertions are all reported. The runner retains
container exit codes and continues through the remaining cases and repetitions after a completed case fails
verification.

Invalid baselines invalidate subsequent recovery comparisons. Fault timing checks also reject reversed events and
incorrect fault durations. Reverse-only checks still require a completed server result. Malformed client JSON does not
hide independent carrier assertions. The collector rejects missing event payloads and preserves subprocess failures even
when the producer emitted an otherwise complete result.

The verifier checks `start.test_start` in the client result and every required server result against the prescribed
protocol, direction, stream count, block size, duration, and rate settings. Each direction must have positive byte
counts at both endpoints. The sender and receiver durations must each reach the requested duration with a one-second
completion allowance. For each required server result, the verifier checks the server's own receive duration for forward
traffic and send duration for reverse traffic. Each local byte count must be positive and match the same server counter
reported to the client. Data in flight can make the two endpoints' counts differ. The summary derives goodput from
receiver bytes and elapsed time.

Ordinary single-lane cases check the client's TCP active-open count to detect unexpected reconnect attempts. Server
passive-open counts can include discarded child sockets during concurrent handshake processing and are retained only as
supporting evidence. Stall, outage, and address-change cases permit reconnection.

The client captures established sockets and TCP counters before starting iperf3 and again after it finishes. The
stability check therefore includes connection setup and result exchange outside the measured data interval. Healthy
parallel-lane cases permit concurrent admission attempts before the first snapshot. Both configured carrier endpoint
pairs must match across snapshots, with no extra carrier connection attempts between the counter readings.

The asymmetric stall case requires both carriers before fault injection and permits recovery through a new connection.
Rekey cases require a later kernel handshake while the same iperf3 TCP flow remains active.

Results preserve iperf3 JSON, kernel counters, endpoint qdisc settings and counters, socket receive limits, handshake
timestamps, software versions, and WireHop diagnostics. Compare goodput, retransmissions, and changes in both
`UdpRcvbufErrors` and `Udp6RcvbufErrors` across repeated runs on the same engine. The `nstat` counters cover the entire
network namespace. Use per-socket observations to locate receive drops. A rise in `TcpOutRsts` alone cannot identify an
outer carrier reset. The tests use MTU 1420 and fixed public test keys exclusively inside the isolated network.

### Failure diagnostics and cleanup

Before removing endpoints, the runner tries to save their logs, Docker state, process lists, and the server's TCP
sockets. Once the client exits, its process file records the exit status. Early startup failures use the same capture
path. A node also records its addresses, routes, TCP and UDP sockets, WireGuard state, and ephemeral-port settings
before a failing shell exits, preserving evidence that disappears with its network namespace.

Diagnostic write failures do not prevent container and network cleanup. Failure to collect the server's network
counters, WireGuard handshake timestamps, or queue statistics is recorded in `harness-error.txt` and fails verification.

Docker-written `.cid` files identify each created endpoint, and `network.id` records the created test bridge.
Diagnostics and cleanup use those IDs. A name collision preserves the existing resource, including when creation fails
before an endpoint starts. The runner reports removal failures and continues cleaning up the remaining resources. A
cleanup failure makes an otherwise successful run fail and preserves any earlier nonzero exit status.

Fault cases with separate server results keep the client's relay running for up to ten seconds after its producer exits.
The server can still need the relay for final control messages and TCP acknowledgments. A missing completion marker or
failed server producer fails the case. This collection allowance does not extend the traffic duration or the receiver
measurement windows.

Read process exit codes and verification errors together. An invalid or incomplete experiment is different from a
complete receiver window below the recovery threshold.

### Interpreting observations

Capacity changes, RTT steps, stalls, outages, address changes, low rates, and route failures trigger automatic
observation of both endpoints from startup through flow completion. Each observer waits 250 ms between samples. Samples
retain TCP timers, socket identities and memory, qdisc counters, container CPU use, VM CPU counters, and available CPU
pressure data. Environment files include CPU quotas, TCP settings, and tool versions. `runner.txt` records the GitHub
run and commit, executable build metadata, runner image version, Docker engine resources, kernel, Go version, and test
image identity. Observations consume CPU and must be enabled consistently when comparing binaries. In cases that require
stable carriers, an identity change fails verification. Diagnosing the cause requires socket, queue, and timing
evidence. Short transient reconnects can fall inside the product's initial quiet logging period.

Periodic observations retain UDP socket queue occupancy and per-socket drops alongside namespace UDP counters. The
`TcpExt` rows from `/proc/net/netstat` also show when TCP timeouts, timestamp rejections, and reordering counters
increase. Compare changes between snapshots with fault times, relay events, and individual TCP socket samples. Namespace
counters include both carrier and inner connections and cannot identify the affected socket on their own.

For packet attribution, keep captures at both endpoints through both producers' completion and retain capture counters
and wall-to-monotonic clock brackets.
[UDP segmentation offloads](https://www.kernel.org/doc/html/latest/networking/segmentation-offloads.html) can expose
several datagrams as one capture record. Match visible WireGuard receiver indices, counters, and ciphertext prefixes
without treating the aggregate length as an individual datagram length. A truncated record can hide later datagram
headers. Missing matches and zero reported capture drops do not establish a complete packet-loss count.
[Software packet timestamps](https://www.kernel.org/doc/html/latest/networking/timestamping.html) are not application
read times. Record socket-read and ingress handoff times separately. The remote endpoint uses a background UDP reader,
so data can wait after the socket read and before ingress accepts it.

These cases establish connectivity and recovery under the specified faults. Their endpoint-egress netem settings and
short flows do not establish comparative WAN throughput or multipath capacity aggregation. For performance comparisons,
use [the routed performance harness](../performance/README.md), or apply impairments on an intermediate router or
receiver ingress and verify traffic through the configured queues. Run each candidate separately before testing the
combined lanes. Keep workloads sequential on the same engine and record per-path traffic, retransmissions, and latency
along with goodput. See the [netem limitations](https://man7.org/linux/man-pages/man8/tc-netem.8.html#LIMITATIONS) for
the effect of TCP Small Queues on sender-side emulation.

## UDP socket recovery

An additional opt-in Go test exercises actual Linux `prohibit`, `blackhole`, and `unreachable` routes against both UDP
endpoint implementations. It verifies delivery through the same endpoint before and after every fault. Batch tests
inject `EINTR` around actual UDP syscalls, including interruption after a partial write, and check for lost or
duplicated datagrams. Run these tests only inside a disposable network namespace:

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go test -c -o /tmp/wirehop-datagram.test ./internal/datagram
docker run --rm --network none --read-only --cap-add NET_ADMIN \
  -e WIREHOP_TEST_ROUTES=1 -v /tmp/wirehop-datagram.test:/datagram.test:ro \
  wirehop-integration /datagram.test \
  -test.run 'TestUDPRouteRecovery|TestLinuxUDPBatch.*Interrupted' -test.v
```

## CI coverage

The route test is skipped during ordinary `go test` runs. CI runs the socket recovery tests in isolation and selects
representative kernel flow cases, including directional multipath recovery, low-rate TCP/WSS and multipath,
shared-capacity changes with simultaneous bidirectional traffic, changing RTT, a twelve-second interruption, and address
replacement. The kernel job uses an explicit Ubuntu version. It repeats the bidirectional RTT cases, their native
control, native low-rate traffic, and distinct-port low-rate carriers three times on the same runner. The selected cases
are listed in [the test workflow](../../.github/workflows/test.yaml). The complete matrix remains available through
`run.sh` without case arguments.
