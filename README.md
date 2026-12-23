# WireHop

[![Test](https://github.com/aofei/wirehop/actions/workflows/test.yaml/badge.svg)](https://github.com/aofei/wirehop/actions/workflows/test.yaml)
[![codecov](https://codecov.io/gh/aofei/wirehop/branch/master/graph/badge.svg)](https://codecov.io/gh/aofei/wirehop)
[![Go Reference](https://pkg.go.dev/badge/github.com/aofei/wirehop.svg)](https://pkg.go.dev/github.com/aofei/wirehop)

A multipath relay for WireGuard over TCP-based transports.

WireHop carries WireGuard UDP packets across one or more long-lived TCP, TLS, WebSocket, or secure WebSocket lanes. It
is intended for networks where native UDP is blocked, unstable, rate limited, or otherwise less usable than available
TCP paths.

WireHop is WireGuard-aware but is not a WireGuard peer. It classifies public WireGuard message structures so it can
prioritize handshake traffic, duplicate control packets, enforce short packet deadlines, and schedule transport data. It
never decrypts or authenticates WireGuard cryptographic content and preserves complete datagrams by default.

Use [client and server](#client-and-server) to carry traffic over TCP-based lanes. Use
[direct UDP forwarding](#direct-udp-forwarding) when you only need local forwarding, target discovery, or reserved field
translation. The [design document](docs/design.md) describes the scheduling model, wire protocol, and recovery rules.

## Build and test

Building from source requires Go 1.27 or later.

```sh
go build ./cmd/wirehop
./wirehop --version
go test -race ./...
```

The examples below assume `wirehop` is on your `PATH`. To run the local build from the repository root, use `./wirehop`.
Run `wirehop help client`, `wirehop help server`, or `wirehop help forward` for the complete options and environment
variables for each command.

On Linux, use a binary or container image for the host kernel's architecture. User-mode emulation across different byte
orders can silently merge UDP datagrams during [segmentation](docs/design.md#udp-batching-and-buffer-ownership).

Ordinary Go tests require neither a kernel WireGuard interface nor administrator privileges. The optional
[kernel WireGuard integration tests](test/integration/README.md) use isolated Docker containers to check TCP and UDP
traffic, route failure recovery, and socket interruption handling. The
[routed performance tests](test/performance/README.md) compare individual and combined lanes under controlled load.

## Basic usage

### Client and server

Run matching client and server builds and upgrade both ends together. Earlier builds can use incompatible admission or
frame layouts under the same V1 version and `wirehop.v1` WebSocket subprotocol. Older clients can also reject a server's
RTT calibration `CANCEL` as a protocol violation.

Generate a high-entropy token once and set the same `WIREHOP_TOKEN` value in both environments.

```sh
export WIREHOP_TOKEN="$(openssl rand -hex 32)"
```

The command generates 256 random bits encoded as hexadecimal. Running it independently on each host produces different
keys. The token must be nonempty and may contain at most 4096 bytes. Admission requests never transmit the key.

Start a secure WebSocket server and allow one exact logical WireGuard UDP target. Replace the certificate and key paths
and the target address with your own values.

```sh
wirehop server \
  --listen wss://:443/_wirehop \
  --tls-cert /path/to/fullchain.pem \
  --tls-key /path/to/private-key.pem \
  --allow-target wg.example.com:51820
```

On the client, replace `relay.example.com` with the server hostname covered by the certificate. Keep the target name and
port identical to the server's allowed target. If the server cannot bind port 443, choose an available port such as 8443
and specify it in both the server's `--listen` URL and the client's `--lane` URL.

```sh
wirehop client \
  --listen 127.0.0.1:51821 \
  --target wg.example.com:51820 \
  --lane wss://relay.example.com/_wirehop
```

The server resolves and reaches `wg.example.com:51820` from its own network. If the WireGuard peer listens in the same
network namespace as the server, you can use `127.0.0.1:51820` for both `--allow-target` and `--target`. The client
connects to the relay directly or through a configured WebSocket proxy.

### Direct UDP forwarding

Use `wirehop forward` when the local machine can reach the remote WireGuard endpoint over UDP and only needs a local
relay.

```sh
wirehop forward \
  --listen 127.0.0.1:51821 \
  --target wg.example.com:51820
```

The forwarder resolves the target locally and needs no WireHop server or `WIREHOP_TOKEN`. Choose a target outside the
forwarder's own listener. Returning traffic to the listener creates a [forwarding loop](#route-exclusion).

### WireGuard configuration

For either example, configure WireGuard on the machine running the client or forwarder.

1. Set `Endpoint = 127.0.0.1:51821` in the remote peer's `[Peer]` section. Keep its public key and allowed IPs. Leave
   WireGuard's own `ListenPort` unset or choose a different port from WireHop's UDP listener
2. Set an explicit [interface MTU](#wireguard-interface-mtu) and check [route exclusion](#route-exclusion) before
   bringing up the interface. Even a split tunnel can capture the route to the relay, proxy, target, or DNS resolver
3. Send traffic to an address covered by the peer's allowed IPs. Check the latest handshake and transfer counters with
   `wg show`. A listening WireHop socket alone does not establish a WireGuard handshake

### Startup and diagnostics

For `client` and `forward`, use an IP literal and port for `--listen`, such as `127.0.0.1:51821` or `[::1]:51821`. The
listener and the remote target can use different address families. Bind to loopback unless the local WireGuard device
needs to reach the listener over a trusted network.

Each client or forward listener serves one local WireGuard UDP source at a time. Replies go to the address and port of
the latest structurally valid local packet, allowing source changes after a restart. Give concurrent local WireGuard
devices separate listeners and instances, since sharing one listener can send replies to the wrong device.

Successful startup on fixed ports and graceful shutdown are silent. If you request a dynamic UDP port with
`--listen 127.0.0.1:0`, read the selected address from standard output and use it as the WireGuard endpoint. For a
wildcard bind, pair the printed port with a specific address reachable from WireGuard.

| Command | Startup behavior | When the dynamic address is printed |
| --- | --- | --- |
| `client` | Holds fresh packets in a bounded priority queue while lanes connect | As soon as the local UDP socket is bound |
| `forward` | Discards packets until the target resolves and a target socket opens | After both local and target sockets are ready |
| `server` | Prepares every listener within one shared 30-second budget before serving | Only nonzero ports are supported |

Neither address announcement confirms a WireGuard handshake. The client retries recoverable connection and
session-creation failures independently on each lane. The forwarder retries target DNS failures, including missing
records and answers with no usable addresses. Each attempt has a deadline. Retries use jittered backoff without an
overall startup deadline. Invalid options and local bind failures terminate startup. The forwarder also exits if it
cannot open any usable target socket.

After 30 seconds of preparation failures, further failures produce at most one warning per minute. Recovery produces one
message if a warning was emitted. Repeated short-lived lane connections follow the same warning policy and require 30
seconds of sustained service for recovery. UDP socket errors also produce rate-limited diagnostics.

Help is written to standard output. Diagnostics and warning logs are written to standard error. Command-line and
environment validation errors exit with status `2`, runtime failures exit with status `1`, and help or signal-driven
graceful shutdown exits with status `0`.

### Server in Docker

To run the [secure WebSocket server](#client-and-server) in a container, set the shared `WIREHOP_TOKEN` on the host.
Keep the certificate chain and private key outside the Docker build context. This example mounts
`$HOME/.config/wirehop/certs` at runtime. The image runs as `nobody`, so that user needs read access to the mounted
files. Publish host TCP port 443 and listen on port 8443 inside the container.

```sh
docker build -t wirehop .
docker run --rm --read-only -e WIREHOP_TOKEN -p 443:8443 \
  --mount "type=bind,src=$HOME/.config/wirehop/certs,dst=/certs,readonly" wirehop server \
  --listen wss://:8443/_wirehop \
  --tls-cert /certs/fullchain.pem \
  --tls-key /certs/private-key.pem \
  --allow-target wg.example.com:51820
```

The client still connects to port 443. Choose a target reachable from the container. With Docker bridge networking,
`127.0.0.1` refers to the container itself. Use the same target name and port in the client's `--target`.

## Carrier schemes

| Scheme | Carrier | Intended use |
| --- | --- | --- |
| `tcp://` | Raw TCP | Trusted networks and performance baselines |
| `tls://` | TLS over TCP | Direct production connections |
| `ws://` | WebSocket over TCP | Trusted networks and local reverse-proxy tests |
| `wss://` | WebSocket over TLS | Restricted networks and production reverse proxies |

WebSocket URLs default to port `80` for `ws://`, port `443` for `wss://`, and path `/`. Raw `tcp://` and `tls://` URLs
require an explicit port and cannot include a path. All schemes reject user information, query strings, and fragments.
Set `--allow-insecure` on each client or server configured with a plaintext `tcp://` or `ws://` URL.

A server can repeat `--listen` for different bind addresses. Two paths or schemes cannot share a listen socket. All
secure listeners share one certificate and key. The client verifies the certificate against the URL hostname by default.
To connect by IP using a certificate issued for a DNS name, set `--tls-server-name` to that name. The override applies
to every secure lane.

### Fixed lane addresses

To pin one lane to a specific IP address, replace its `--lane` option with a declaration such as
`--lane 'url=wss://relay.example.com/_wirehop,resolve=203.0.113.10'`.

The structured form takes exactly one `url` and one `resolve` in either order, without spaces around the comma. If the
URL contains a comma, quote the entire CSV field inside the shell argument, as in
`--lane '"url=wss://relay.example.com/a,b",resolve=203.0.113.10'`.

`resolve` requires a DNS hostname in the URL and accepts one unbracketed unicast IPv4 or IPv6 address without a zone.
IPv6 link-local addresses cannot be used as fixed results. The fixed address changes only the socket destination. Unless
`--tls-server-name` explicitly overrides TLS identity, the URL continues to control the port, HTTP Host, TLS SNI,
certificate hostname, carrier scheme, and WebSocket path.

### WebSocket proxies

Only `ws://` and `wss://` lanes honor the standard `HTTP_PROXY`, `HTTPS_PROXY`, and `NO_PROXY` environment variables.
Secure WebSocket lanes use HTTPS proxy selection and a CONNECT tunnel through HTTP or HTTPS proxies. Selected `socks5`
and `socks5h` proxy URLs use native SOCKS tunneling. SOCKS user info requires a 1-255 byte username and a password of at
most 255 bytes. Use a hostname or a unicast IP address for the proxy. Enclose IPv6 literals in brackets, as in
`http://[2001:db8::1]:8080`. IPv6 link-local addresses also require a zone identifier. Encode its percent sign as `%25`
in a URL, as in `http://[fe80::1%25eth0]:8080`.

A WebSocket lane with a fixed `resolve` address or an IPv6 zone in the lane URL requires a direct connection. If a
forward proxy is selected, the client rejects the configuration before binding its UDP socket. Add the URL hostname to
`NO_PROXY` for a fixed lane. For a scoped IPv6 destination such as `[fe80::1%25eth0]`, use the address without brackets
or the zone, as in `NO_PROXY=fe80::1`.

A reverse proxy must preserve the exact escaped path, `Authorization` header, WebSocket Upgrade, `wirehop.v1`
subprotocol, and the `WWW-Authenticate` and `WireHop-Rejection` response headers. Each offered subprotocol may appear
only once across all request fields. If the request includes `Origin`, preserve the matching `Host` header, including
any explicit port. The proxy must not cache or intercept WireHop admission responses. For nginx, use
`proxy_intercept_errors off` in the WireHop location. If the proxy terminates TLS and connects to a plaintext upstream,
configure a `ws://` server listener with `--allow-insecure` on a trusted network. Clients still use `wss://`. Allow
binary messages up to 131,108 bytes and keep the connection open across idle Ping intervals of up to 15 seconds. WireHop
does not follow redirects or negotiate WebSocket compression.

## Multipath lanes

Repeat `--lane` up to 16 times to create independent full-duplex connections in one session. All addresses must lead to
the same WireHop server process. If a load balancer distributes connections across instances, route all lanes and
reconnects for a session to the instance that created it. Instances do not share session state.

```sh
wirehop client \
  --listen 127.0.0.1:51821 \
  --target wg.example.com:51820 \
  --lane 'url=wss://relay.example.com/_wirehop,resolve=203.0.113.10' \
  --lane 'url=wss://relay.example.com/_wirehop,resolve=203.0.113.11' \
  --lane 'url=wss://relay.example.com/_wirehop,resolve=2001:db8::10'
```

Each flag occurrence defines one stable lane identity and one TCP connection. Repeating the same canonical URL and
`resolve` value creates multiple connections in the same path group. A different URL or fixed resolution creates a
different path group. WireHop selects a primary independently for each direction. It uses bounded padding to measure
alternative paths and can promote a faster one. WireGuard handshakes and cookie replies use at most two copies,
preferring different groups.

With two or more healthy path groups, capacity discovery can start before the first WireGuard packet. Before a primary
is selected, each direction can send up to 2 MiB of padding per probe period on a representative lane in each group.
With a primary, one alternative at a time can receive a [larger sample](docs/design.md#capacity-discovery). All lanes in
a group share a 30-second cooldown after a probe period. Restarting discovery requires recent nonempty transport data.
Unless a packet is blocked, this traffic must also reach a threshold based on the primary's rate. WireGuard keepalives
alone do not restart discovery. Repeating one identical lane declaration creates only one group and uses no discovery
padding.

Ordinary transport waits in the bounded ingress queue while the primary's unsent budget is full. Local carrier
commitment wakes admission without waiting for a peer report. Peer parsing feedback independently controls committed
flight. These limits reduce application backlog but do not guarantee a packet-delivery latency.

On Linux, WireHop requests a 16 KiB `TCP_NOTSENT_LOWAT` threshold for carrier kernel unsent admission. This is
independent from the application's queued-data budget and parsing-feedback credit. WireHop inherits the endpoint's TCP
congestion controller and preserves send-buffer autotuning. The socket policy is local to WireHop and requires no
host-wide sysctl change. Kernels or socket types that do not implement the option retain their existing write-queue
policy. Other platforms use their native kernel write-queue policy.

Start with one lane and measure each candidate separately. Two repeated declarations can isolate a single carrier stream
stall, but additional connections do not establish additional physical bandwidth. Paths with different delays can
reorder packets and reduce inner TCP goodput below the best single-lane result. WireHop forwards received datagrams
without waiting for packet ID order. Capacity discovery adds bounded carrier traffic and does not guarantee aggregation
or the lowest interactive latency. Compare sustained goodput and latency in both directions, with both single and
concurrent inner flows, before retaining extra lanes.

The client races carrier preparation and session admission across configured lanes, selects the first successful
candidate, and cancels the others. Only the selected session carries WireGuard packets. The remaining lanes reconnect
and join that session concurrently.

The client uses the [error disposition and admission state](docs/design.md#error-classification) to decide whether to
reconnect or disable one lane, replace the session, or stop. Healthy lanes continue when a single lane fails. Each
retryable lane reconnects independently with increasing generations and full-jitter backoff. After the first session
succeeds, retryable session replacement continues without an overall recovery deadline. A permanent lane failure writes
one warning when another lane supervisor keeps the client running. Peer errors include the numeric `error_code` and
`disposition_id` alongside their names `error_name` and `disposition`. Brief individual lane reconnects remain silent.

## Target resolution and failover

`--target` and `--allow-target` accept an IP literal or ASCII DNS hostname with an explicit, nonzero UDP port. Enclose
IPv6 literals in brackets, as in `[2001:db8::1]:51820`. Targets cannot use IPv6 link-local addresses or zone
identifiers. For a client session, the server checks the canonical target name and port before DNS resolution. Allowing
an IP address does not authorize a hostname that resolves to it. Repeat `--allow-target` for each permitted endpoint.
The `forward` command resolves its target locally and has no target allowlist.

DNS target names are resolved as absolute names, without appending resolver search suffixes. Use the complete DNS name
when the deployment normally relies on a search domain, such as a Kubernetes service's full cluster DNS name. Carrier
hostnames use the dialer's normal resolver behavior.

A DNS target may return multiple IPv4 and IPv6 addresses. All records must represent the same logical WireGuard peer,
whether they reach one dual-stack server or multiple servers configured with the same WireGuard identity. WireHop
initially sends handshake initiations to the bounded candidate set and uses WireGuard's public sender and receiver
indexes to route responses and subsequent transport data to the candidate selected by the local WireGuard
implementation. The set contains at most 16 usable addresses and includes both IP families when available. Each
transport packet uses only one candidate.

Handshake Initiation packets and target-side UDP errors request rate-limited DNS refreshes without delaying the current
packet. A successful refresh replaces the handshake fan-out set, while a lookup failure retains the last successful
result. A change to the answer does not restart a forwarder or replace a relay session or its lanes.

Until WireGuard confirms a candidate, transport packets with no known receiver index use a fallback from the current
answer. Established transport traffic keeps its selected candidate across answer reordering and rotating subsets. A
routine rekey first uses that confirmed candidate. Only an unanswered handshake retry after five seconds discovers
alternatives. Delayed old-key traffic cannot move the confirmed selection back to an earlier backend. Backends sharing a
WireGuard identity still have independent NAT and TCP connection state, so failover cannot preserve that state.

## Reserved field translation

WireHop recognizes the one-byte WireGuard message type independently from the following three-byte reserved field. When
`--reserved` is omitted, it preserves all three reserved bytes in both directions. A WireGuard implementation that
already handles a nonzero reserved value therefore uses WireHop transparently and must leave `--reserved` unset.

The client and direct forwarder can instead translate between a standard local WireGuard implementation and a remote
endpoint that applies the inverse boundary translation for one fixed nonzero reserved value. `--reserved` accepts the
canonical Base64 encoding of exactly three bytes and rejects the all-zero value. The client below sends `01 02 03` in
the reserved field by setting `--reserved AQID`.

```sh
wirehop client \
  --listen 127.0.0.1:51821 \
  --target wg.example.com:51820 \
  --lane wss://relay.example.com/_wirehop \
  --reserved AQID
```

For [direct UDP forwarding](#direct-udp-forwarding), set `--reserved` on the forwarder itself.

```sh
wirehop forward \
  --listen 127.0.0.1:51821 \
  --target wg.example.com:51820 \
  --reserved AQID
```

With `--reserved`, the local WireGuard implementation must use the standard zero reserved field. The client or forwarder
overwrites that field on packets read from the local endpoint. On packets returning from the target, it requires the
configured value and clears the field before local UDP delivery. A mismatch is dropped as an invalid target datagram. A
WireHop server remains unaware of a client's configured value and relays the complete on-wire packet unchanged. The
reserved field is public header metadata rather than authentication material.

## Network interruption and mobile use

Carrier connections can reconnect from a different client address while retaining the local UDP listener and session.
The server keeps a detached session and its target UDP sockets for 2 minutes by default. When session capacity is full,
a new creation can evict the oldest detached session. Sessions with active lanes or accepted join reservations are
protected. If the old session has expired or been evicted, the client creates another session.

After WireHop writes a Ping, ten seconds without a valid incoming frame while the Pong is pending triggers a timeout.
Idle lanes can wait up to 15 seconds between Pings, so detection can take longer than ten seconds. Each complete carrier
write has its own ten-second budget. Partial write progress does not extend it. On either timeout, WireHop discards
unsent carrier bytes and reconnects without waiting for a TLS shutdown exchange. Packet lifetime remains five seconds,
so a long outage does not replay a large stale backlog. These limits tolerate multi-second delay without promising
uninterrupted service across every network transition. WireHop Ping terminates at the relay. To retain an idle NAT
mapping on the UDP leg, configure WireGuard's
[`PersistentKeepalive`](https://www.wireguard.com/quickstart/#nat-and-firewall-traversal-persistence) on the peer behind
NAT.

Restored connectivity does not guarantee immediate progress in an existing TCP flow inside WireGuard. The inner TCP
sender can remain in retransmission backoff after delay or loss. Reconnecting a carrier or refreshing its RTT does not
reset that sender's timer.

Linux and Darwin protocol clocks include system suspend. Established lanes and pending connection attempts compare that
clock with Go runtime elapsed time to discard obsolete work after resume. Detection waits for a scheduled check, which
can take up to 15 seconds on an idle lane when runtime timers pause. There is no native Android or iOS lifecycle or
network-change integration. OS background execution restrictions still apply. Wi-Fi and cellular switching therefore
uses connection failure and retry, with possible interruption rather than seamless connection migration.

## Route exclusion

Carrier traffic must not enter the WireGuard tunnel that depends on WireHop. On Linux, a nonzero `--fwmark` applies
`SO_MARK` to every carrier socket before `connect` and to local DNS sockets used to resolve the first hop, including a
forward proxy. The examples below assume your routing policy sends packets marked `51820` outside the tunnel.

```sh
wirehop client \
  --listen 127.0.0.1:51821 \
  --target wg.example.com:51820 \
  --lane wss://relay.example.com/_wirehop \
  --fwmark 51820
```

The `forward` command has the same route-exclusion requirement. WireGuard sends packets to the local forwarding address,
so the forwarder's real target traffic must bypass that tunnel. Use `--fwmark` on the forwarder to mark both its
upstream UDP sockets and its DNS resolver sockets.

```sh
wirehop forward \
  --listen 127.0.0.1:51821 \
  --target wg.example.com:51820 \
  --fwmark 51820
```

For same-port forwarding, WireHop rejects a target IP matching the listener and filters matching addresses from each DNS
answer. A wildcard bind also excludes loopback addresses covered by the socket. Check other local interface addresses,
routing rules, and address translation yourself. Any route back to the listener can create a UDP loop.

The mark defaults to zero, which leaves sockets unmarked. Match the value to your policy-routing rule. On other
platforms, deployments require external routes that exclude carrier endpoints, direct forwarding targets, forward
proxies, and the DNS paths used to resolve them.

Setting `--fwmark` requires `CAP_NET_ADMIN`, or `CAP_NET_RAW` on Linux 5.17 and later. A non-root process or container
must receive that capability explicitly. The option marks sockets but does not install policy-routing rules.

## WireGuard MTU and UDP receive capacity

### WireGuard interface MTU

Set an explicit MTU on the WireGuard interface whose endpoint points at WireHop. With `wg-quick`, automatic MTU
detection can follow the route to `127.0.0.1` or `::1` and derive an oversized MTU from loopback. The actual UDP leg
between WireHop and the remote WireGuard peer can have a much smaller path MTU.

An interface MTU of 1420 is a starting point when every UDP leg has a path MTU of at least 1500 bytes.

```ini
[Interface]
MTU = 1420
```

Choose a smaller value when the actual UDP path requires it. Check the active interface with `ip link show wg0` and its
endpoint with `wg show wg0 endpoints`. WireHop preserves complete encrypted datagrams and cannot change the inner
WireGuard interface MTU or clamp encrypted TCP MSS. TCP carrier frames can span TCP segments, so the outer TCP MSS alone
does not determine the WireGuard MTU.

### Carrier overhead

WireHop adds 2 to 15 bytes for standard transport packets and 6 to 19 bytes for other datagrams. For example, a
1452-byte transport packet with a four-byte ID and four-byte deadline adds 7 bytes with zero reserved bytes or 11 with
nonzero reserved bytes. The [Data frame layout](docs/design.md#data) explains how the sender omits the standard
transport prefix and the receiver restores it. TCP/IP, TLS records, and WebSocket frames add carrier overhead. WireHop
can combine ready frames in one write without waiting for more traffic.

WireHop framing and TCP, TLS, or WebSocket headers are absent from the datagram delivered to WireGuard, so do not
subtract them again from that UDP path's MTU. The outer TCP path still obeys its own PMTU and MSS constraints through
segmentation and reassembly. Broken TCP PMTU discovery can stall the carrier and requires diagnosis of that path.
Application writes and TCP segmentation do not preserve WireHop frame boundaries. Smaller packets can change loss
recovery and latency, but tuning requires workload measurements rather than assuming one frame per TCP segment.

WireHop timing requests validate the carrier and feedback path. They terminate at WireHop and cannot establish the
server-to-peer UDP path MTU. Reverse-proxy message limits and idle timeouts must also suit the carrier.

The `forward` command uses direct UDP and adds no WireHop framing or packet-length overhead. Reserved translation does
not change the WireGuard datagram length.

### UDP receive capacity and errors

WireHop requests a 4 MiB receive buffer for each local and target UDP socket to absorb bursts. Linux may silently cap
the request at `net.core.rmem_max`. If the OS rejects the request, WireHop logs a warning and keeps the default buffer
size. WireHop does not modify system-wide limits.

On Linux, check the limit with `cat /proc/sys/net/core/rmem_max`. Run `ss` and `nstat` in WireHop's network namespace.
The WireHop image omits both tools, so for Docker deployments use a diagnostic container with iproute2 that shares
WireHop's network namespace.

Compare `nstat -az UdpRcvbufErrors Udp6RcvbufErrors UdpSndbufErrors Udp6SndbufErrors` before and after a transfer. An
increase in `UdpRcvbufErrors` or `Udp6RcvbufErrors` indicates kernel receive drops even if no UDP operation returned an
error. These counters cover the entire namespace. To identify the affected socket, run `ss -u -a -m` while WireHop is
running and check the drop count (`d`) in each socket's `skmem` output.

On servers, account for up to two target UDP sockets per session when adjusting system receive limits. Kernel socket
memory is separate from WireHop's aggregate packet retention budget.

Temporary UDP network failures drop affected datagrams while preserving the endpoint for later traffic. This includes
ICMP errors, route rejection or blackholing, buffer pressure, and write deadlines. The same recovery policy applies to
the client, server, and direct forwarder. It preserves the socket, but cannot prevent inner connections from timing out
if the network remains unavailable long enough.

## Security model

The server permits only exact canonical `--allow-target` host and port entries. Authorizing a DNS target delegates its
address selection to the server's configured name service, so the operator must trust that hostname's DNS authority and
all returned records. Session creation uses the long-term token. The server returns a random ephemeral session secret
for subsequent lane joins. Every carrier authenticates both hellos with HMAC-SHA256 and uses fresh nonces and bounded
timestamp skew. WebSocket clients send the signed client hello in `Authorization` during Upgrade. The first binary
message carries the signed server hello on success. The server remembers creation nonces and requires increasing
connection generations for each stable lane ID on joins. Signed admission responses include the server time and echo the
request nonce, except that a raw TCP or TLS rejection for an unsupported version can use a zero nonce. If an otherwise
authenticated request falls outside the timestamp window, the client learns the server time and retries without changing
the system clock.

The client and forward UDP listeners have no WireHop authentication. Bind them to loopback or another protected
interface unless deliberately serving trusted hosts. A reachable sender can consume forwarding capacity with
structurally valid WireGuard packets even though the remote WireGuard endpoint still authenticates and rejects forged
ciphertext. Direct forwarding relies only on WireGuard for remote packet authentication and does not use the WireHop
admission protocol.

WireGuard packets are already encrypted, but TLS still protects authorization material, target metadata, session
secrets, lifecycle controls, timing information, and the carrier against observable manipulation. TLS carriers require
TLS 1.2 or later. HMAC admission does not encrypt the returned session secret or later control frames on `tcp://` or
`ws://`. Use `tls://` or `wss://` on untrusted networks.
