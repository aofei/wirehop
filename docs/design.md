# WireHop product and technical design

## Overview

WireHop is a multipath relay that carries WireGuard UDP packets over TCP-based carrier lanes. It is designed to maximize
useful goodput, reduce latency under load, and improve path resilience on networks where native UDP is blocked,
unstable, or rate limited.

The client and server use independent carrier connections for measured path selection and recovery. The direct forwarder
handles deployments where the target is already reachable over UDP. Both modes inspect public WireGuard headers and
preserve complete datagrams unless the local endpoint translates the three-byte reserved field. The WireGuard peers
retain responsibility for cryptography and peer authentication.

The [README](../README.md#basic-usage) covers setup. The sections below follow the packet path and its operating limits.

- Both modes share the [architecture](#basic-architecture), [packet classification](#wireguard-packet-awareness), and
  [UDP endpoint and target rules](#udp-endpoints-and-targets)
- Relay sessions add [lanes](#lane-model), [startup](#client-startup-and-availability-policy),
  [session recovery](#session-lifecycle-and-recovery), [scheduling](#multipath-scheduling),
  [packet delivery](#packet-delivery-policy), [queueing](#queue-and-deadline-policy), and
  [migration](#connection-abandonment-and-packet-migration)
- The [admission model](#authentication-model), [data path](#data-path-io), [wire format](#frame-protocol), and
  [protocol tradeoffs](#protocol-design-tradeoffs) define how the two ends communicate
- The [CLI](#cli-model), [resource limits](#default-resource-and-timing-limits), [diagnostics](#observability), and
  [deployment guidance](#deployment-guidance) cover operation

## Basic architecture

### Client and server

Each relay session binds one local UDP listener to one authorized logical WireGuard target through one or more
full-duplex carrier lanes. The lanes can use different addresses, IP families, and carrier schemes.

| Scheme | Role | Production use |
| --- | --- | --- |
| `tcp://` | Insecure raw TCP stream | No, trusted networks and benchmarks only |
| `tls://` | Raw TCP stream protected by TLS | Yes |
| `ws://` | Insecure WebSocket stream | No, local tests and trusted networks only |
| `wss://` | WebSocket over TLS | Yes |

```mermaid
flowchart TB
  LocalWG["Local WireGuard endpoint"] <--> ClientUDP["Client UDP listener"]
  ClientUDP <--> ClientSession["Client session<br/>Scheduler and receiver"]
  ClientSession <--> LaneA1["Path group A<br/>Lane A1"]
  ClientSession <--> LaneA2["Path group A<br/>Lane A2"]
  ClientSession <--> LaneB1["Path group B<br/>Lane B1"]
  LaneA1 <--> CarrierListeners["Server carrier listeners"]
  LaneA2 <--> CarrierListeners
  LaneB1 <--> CarrierListeners
  CarrierListeners <--> ServerSession["Server session<br/>Scheduler and receiver"]
  ServerSession <--> TargetEndpoint["Authorized UDP target"]
  TargetEndpoint <--> TargetWG["One WireGuard peer at one or more addresses"]
```

The path groups and lanes are illustrative. Each lane-to-listener edge is an independent full-duplex carrier stream.
Forward and reverse proxies may appear on that edge without changing the session topology.

### Direct UDP forwarding

The `forward` command connects a local WireGuard UDP listener directly to one logical target. Each direction forwards
synchronously. The forwarder shares the client's local packet filtering and reserved field translation and the server's
target resolution and WireGuard index routing. It uses no carrier, session, WireHop admission, scheduler, or relay
queue.

## WireGuard packet awareness

Every local and target UDP reader checks the one-byte message type and packet length before forwarding. A three-byte
reserved field follows the type.

| Type | Meaning | Length rule |
| --- | --- | --- |
| `1` | Handshake initiation | Exactly 148 bytes |
| `2` | Handshake response | Exactly 92 bytes |
| `3` | Cookie reply | Exactly 64 bytes |
| `4` | Transport data | At least 32 bytes |

Transport ciphertext is normally padded to a 16-byte boundary, but WireGuard caps that padding at the interface MTU. A
full-MTU packet can therefore produce a transport datagram whose length is not a multiple of 16.

Standard WireGuard sends a zero reserved field:

```text
01 00 00 00
02 00 00 00
03 00 00 00
04 00 00 00
```

Classification uses only the first byte for the message type. The three reserved bytes may be nonzero and do not change
packet lengths or public sender and receiver index offsets.

The WireGuard endpoint performs MAC checks, decryption, replay protection, and peer selection. In relay sessions,
classification also determines queue priority, duplication, packet lifetime, and scheduling.

### Reserved field handling

When `--reserved` is omitted, the data path treats the complete three-byte reserved field as opaque and preserves it in
both directions. A local WireGuard implementation that already applies a nonzero reserved value must therefore leave
`--reserved` unset. The server preserves the value without applying a translation policy.

The client and direct forwarder optionally translate one fixed nonzero value at their local UDP boundary. The remote
endpoint must apply the inverse translation outside standard WireGuard cryptographic processing. The value is configured
as the canonical Base64 encoding of exactly three bytes and is not carried separately in the WireHop wire protocol.
Translation follows these rules:

- A locally produced packet has byte offsets 1 through 3 overwritten before scheduling or direct upstream delivery
- A returning packet must carry the configured value or it is dropped as an invalid target datagram
- A matching returning packet has byte offsets 1 through 3 cleared for synchronous local UDP delivery
- The original returning payload is restored after the UDP write, preserving caller ownership

The local endpoint wrapper translates in place. Read payloads are caller-owned and inbound UDP writes are serialized.
Translation preserves datagram length, packet ID, deadline, and scheduling class. A nonzero reserved value prevents the
Data encoder from omitting the standard four-byte transport prefix. The scheduler accounts for the actual encoded size
after translation.

The CLI reserves the all-zero value for disabled translation and rejects it as an explicit option. Local peers that need
different fixed values require separate client sessions or direct forwarder processes.

## UDP endpoints and targets

### Target policy

The server is not an open UDP relay. It requires an explicit target allowlist, and a client can create a session only
for an allowed target.

The `client --target`, `server --allow-target`, and `forward --target` options accept an IP literal or ASCII RFC 1123
hostname with an explicit, nonzero UDP port. Hostnames are lowercased and a trailing DNS root label is removed. IP
literals and decimal ports use their canonical text forms. IPv4-mapped IPv6 addresses, unspecified addresses, multicast
addresses, the IPv4 limited broadcast address, IPv6 link-local addresses, and IPv6 zone identifiers are rejected.

A hostname consisting only of decimal digits and dots is rejected because it is ambiguous with noncanonical IPv4
notation. DNS lookups use the canonical hostname as an absolute name, so resolver search suffixes do not change the
authorized identity.

Authorization compares the complete canonical logical target, including its hostname and port, before any DNS lookup. It
never authorizes a hostname by comparing one transient resolution result with an IP-literal allowlist entry. CNAMEs and
returned addresses do not replace the authorized identity. Wildcards and service-name ports are not supported.

Authorizing a DNS target delegates address selection to the server's configured name service. A direct forwarder instead
delegates selection to its local name service without an allowlist. In either case, the operator must trust that
hostname's DNS authority and every returned address. All records must represent the same logical WireGuard peer. They
may reach one dual-stack server or multiple servers configured with the same WireGuard identity. This invariant is
required because WireHop may send one handshake initiation to every current candidate and later move transport affinity
between them.

Example target allowlist entry:

```text
wg.example.com:51820
```

### Target resolution and socket model

The server creates one target endpoint per session, while a direct forwarder creates one for its process lifetime. An
IP-literal target produces one candidate without invoking the resolver. A DNS target uses the server's resolver during
session creation or the forwarder's local resolver during startup. The result combines A and AAAA addresses, converts
IPv4-mapped results to canonical IPv4, removes duplicates and disallowed addresses, and retains up to 16 candidates in
resolver order. If the first 16 usable addresses belong to one family, the first usable address from the other family
replaces the sixteenth entry when available.

Target readiness requires at least one usable candidate and one usable UDP address family. A server reports a resolution
or socket setup error as a retryable creation failure. A direct forwarder applies the startup policy below.

The direct forwarder binds its local UDP listener before resolving the target. Initial lookup failures, including
timeouts, missing records, and answers without usable addresses, retry until cancellation. Negative answers can change
and are not permanent configuration errors. Retries use full-jitter exponential backoff with the limits in the timing
table and honor system resolver caching. Invalid options and local bind failures are immediately fatal. If no required
address family can open a target UDP socket, the forwarder terminates and releases the local port. A usable family
permits forwarding even when another family cannot open its socket.

While target preparation is pending, the forwarder drains and discards local packets instead of accumulating a startup
queue. Once the target is prepared, it switches to direct bidirectional batch forwarding without readiness checks in the
steady-state loop. Readiness requires both the local bind and target preparation. Cancellation interrupts an active
lookup or backoff, closes the local socket, and waits for forwarding workers to exit.

Each target endpoint owns at most one unconnected IPv4 UDP socket and one unconnected IPv6 UDP socket. Candidates in the
same family share the endpoint's source socket and port. Replies are accepted only from the current DNS candidates, the
current transport candidate, candidates retained by unexpired WireGuard index affinity, or recently replaced candidates
completing an in-flight handshake. The recent-candidate grace is 15 seconds. Removed addresses are excluded from
discovery fan-out, while a confirmed target still receives pinned rekeys. Multiple WireHop sessions and forwarder
processes may use the same logical target without sharing target sockets or routing state.

Before a route is confirmed, a successful refresh replaces a removed fallback address with the first candidate that has
a usable socket. The removed address can still complete an in-flight handshake during the grace period.

The standard resolver does not expose DNS TTL values. WireHop therefore refreshes a DNS target when a WireGuard
handshake initiation or a concrete UDP network error arrives, with at most one lookup every five seconds and one lookup
in flight per target endpoint. A lookup has a 30-second deadline. Successful resolution atomically replaces the
handshake fan-out set. Failure retains the last successful set and established affinity, so a temporary resolver outage
does not break an otherwise usable path.

Target address changes remain internal to the target endpoint. They do not replace a WireHop session, reset packet IDs
or deduplication state, reconnect carrier lanes, or restart a direct forwarder.

Each successful DNS answer is authoritative for subsequent handshake fan-out. WireHop does not accumulate a union of
rotating answers because doing so would retain addresses deliberately removed from DNS. Answer reordering or a changed
subset does not move established transport traffic. Existing public-index affinity remains attached to its recorded
source candidate. Routine rekeys first use the confirmed target, including when DNS has removed it. An unanswered
handshake permits discovery from the latest answer on retry after five seconds. A direct forwarder uses one unconnected
UDP socket per address family rather than one connection per candidate, so this selection does not incur an upstream
connection teardown.

### WireGuard candidate affinity

WireHop uses only WireGuard's public routing fields. It does not authenticate or decrypt WireGuard messages. Target-side
UDP handling preserves complete messages, including the reserved field. The endpoint keeps separate bounded maps for
sender indexes learned from remote handshake initiations and handshake responses. Each entry expires after three
minutes, matching WireGuard's maximum key lifetime, and each map retains at most 1024 entries. A full map evicts the
route with the earliest expiry, using the original observation order to break ties.

Routing follows these rules:

- Initial local Handshake Initiations discover the current DNS candidates until the local WireGuard peer confirms one
- Subsequent local Handshake Initiations use the confirmed candidate first, including during routine rekeying
- An unanswered handshake allows fan-out to the latest DNS candidates on a retry after five seconds
- A remote Handshake Initiation records its sender index and source candidate, but an unsolicited initiation from an
  alternate candidate is ignored while the confirmed target has not entered handshake failover
- A local Handshake Response uses its receiver index to return to the recorded initiator candidate
- A local Cookie Reply uses its receiver index to return to either the recorded initiator or responder candidate
- A remote Handshake Response records its sender index and source candidate, and every candidate response is forwarded
  to the local WireGuard implementation
- A local Transport Data packet uses its receiver index to select the candidate whose initiation or response established
  that index
- Transport Data with no retained index route uses the current candidate and is never fanned out

The local WireGuard implementation emits Transport Data only after authenticating the corresponding handshake exchange.
When the client or forward UDP listener is restricted to that implementation or another trusted boundary, its receiver
index provides WireHop with an indirect selection signal grounded in WireGuard authentication without exposing any key
material. Multiple candidates may answer one initiation, but the first candidate whose response the local peer accepts
gains transport affinity. Each index route can confirm a selection only once. New routes share one observation sequence
across both maps, so two messages in a UDP batch remain ordered even when they share a timestamp. Refreshing an existing
route for the same index and candidate preserves its original position. An older route can still carry its own packets,
but cannot replace a newer confirmed selection. Old-key transport, delayed duplicate responses, and cookies do not move
the preferred target or cancel a pending handshake retry. An unanswered handshake can still select a reachable
alternative after the retry interval, whether or not the previous target remains in DNS.

Successful UDP writes do not prove target reachability. A silent failure can leave transport traffic on the previous
candidate until the local WireGuard implementation initiates another handshake. Recovery therefore depends on WireGuard
handshake timers and candidate reachability, not only on DNS refresh timing. Sharing a WireGuard identity across
backends does not replicate their NAT or application connection state.

```mermaid
sequenceDiagram
  participant L as Local WireGuard
  participant W as WireHop target endpoint
  participant C as Candidate endpoints

  L->>W: Initiation (sender I)
  W->>C: Initiation I to A
  W->>C: Initiation I to B
  C-->>W: Response from A
  W-->>L: Response (sender A, receiver I)
  C-->>W: Response from B
  W-->>L: Response (sender B, receiver I)
  Note over L: Accept response B
  L->>W: Transport Data (receiver B)
  W->>C: Transport Data only to B
```

### UDP endpoint behavior

The client and direct forwarder track the local UDP source address that sent packets to their listener and write replies
back to that address. An unchanged WireGuard peer endpoint normally uses a stable source address and port, but the
process tolerates a source address change after a local WireGuard restart. Because the latest structurally valid local
packet selects that return address, binding the listener to loopback or another trusted local network boundary is an
operational security requirement. A target reply received before any valid local packet establishes this return address
is dropped. Each local listener therefore serves one active WireGuard UDP source at a time. Concurrent WireGuard devices
require separate client or forward instances and listen addresses. The shared WireHop server can still serve their
independent sessions.

UDP reads started with an already canceled or expired context leave pending datagrams untouched.

The direct forwarder runs one synchronous forwarding worker in each UDP direction. Each target socket has a reader that
hands off one batch at a time over an unbuffered channel. The forwarder has no intermediate packet queue and bounds each
UDP write batch to one second. A per-datagram drop does not stop forwarding. Cancellation or a terminal endpoint read or
write failure closes both endpoints, waits for both workers, and terminates the command.

While a session is detached, the server continues draining its target sockets so their kernel receive buffers cannot
grow without bound. It drops replies that cannot meet a packet deadline because no lane is available. On either UDP
side, per-datagram ICMP refusal, reset, route rejection, network unavailability, message-size, buffer-pressure, and
deadline errors drop the affected datagram without destroying the reusable endpoint. Linux `prohibit` and `blackhole`
routes return `EACCES` and `EINVAL`, respectively, even when the socket remains usable. Windows Winsock and completion
errors are normalized before applying this policy. A target-side network error also requests a rate-limited DNS refresh.

## Lane model

A lane is one authenticated, long-lived carrier connection slot. A connected lane owns exactly one current carrier
connection, while a disconnected or connecting lane may own none. Every carrier connection belongs to exactly one lane
and one session.

Every supported carrier maps one lane to one underlying TCP connection:

| Scheme | Carrier stack | TCP connections per lane |
| --- | --- | --- |
| `tcp://` | WireHop over TCP | 1 |
| `tls://` | WireHop over TLS over TCP | 1 |
| `ws://` | WireHop over WebSocket over TCP | 1 |
| `wss://` | WireHop over WebSocket over TLS over TCP | 1 |

One full-duplex TCP connection carries both directions of a lane. WireHop does not create separate upstream and
downstream connections. It does not multiplex multiple lanes or multiple sessions over one TCP connection.

The client supervisor retains the canonical carrier URL, optional fixed resolution, stable lane identifier, path group
identifier, connection generation, and reconnect backoff for each configured lane. Each direction of the scheduler
independently tracks the lane's smoothed round trip time, estimated delivery rate, retained byte backlog, and
deadline-risk state.

## Path group model

A path group is an internal scheduling scope for lanes that are known or conservatively expected to share the same
configured carrier endpoint and a substantial part of the same network bottleneck. It prevents WireHop from assuming
that two TCP connections automatically provide two independent paths or twice the capacity.

Repeated occurrences of the same canonical URL and fixed resolution belong to the same path group. They remain
independent lanes with independent TCP sequence spaces, congestion windows, retransmission queues, measurements, and
lifecycle state. Different fixed resolutions belong to different path groups even when their logical URLs are identical.
A normally resolved URL and an explicitly resolved declaration also belong to different groups.

Canonicalization lowercases DNS names, normalizes IP literals and decimal ports, fills omitted `ws://` and `wss://`
ports with `80` and `443`, uppercases percent-escape digits, and uses `/` for an omitted WebSocket path. Raw `tcp://`
and `tls://` URLs require an explicit port. Canonicalization does not decode path-significant escapes or infer that two
different hostnames or fixed IP addresses reach the same bottleneck.

Carrier URLs reject user information, query parameters, and fragments. Raw `tcp://` and `tls://` URLs cannot contain a
path. WebSocket URLs use their canonical escaped path as an exact admission endpoint.

The client assigns an opaque session-scoped path group identifier to every configured group and authenticates it during
lane creation or join. The server accepts and returns that identifier, binds it to the stable lane identity, and rejects
a reconnect generation that proposes a different group.

Different path groups may still share access links, radio resources, proxies, or server bottlenecks. A path group is a
conservative scheduling and observability boundary, not proof that groups are physically disjoint.

Path groups guide capacity discovery and WireGuard control-packet duplication. A lane in any group can replace a healthy
transport primary if it meets the capacity promotion criteria. RTT, delivery rate, retained backlog, and deadline risk
remain lane-local.

## Lane lifecycle

Lanes are long-lived. Their lifecycle is event-driven rather than age-based, which avoids unnecessary handshakes, packet
reordering, and scheduling instability.

Lane lifecycle states are local to each endpoint. They describe connection establishment and recovery, usable or
impaired service, and terminal outcomes. They are not transmitted as a state enum or a flags field:

| State | Meaning |
| --- | --- |
| `connecting` | The carrier connection is being established |
| `reconnecting` | The lane has no current connection and has a retry scheduled or in progress |
| `active` | The generation is admitted, connected, and available to the scheduler |
| `degraded` | The lane remains connected but receives no new packet assignments while existing work may recover |
| `abandoning` | The lane is being closed without waiting for its outstanding data to drain |
| `rejected` | The lane received a terminal security, policy, or protocol rejection |
| `closed` | The lane or containing session was closed and the lane is no longer scheduled to reconnect |

Retryable and abandonment transitions are:

```mermaid
stateDiagram-v2
  state "connecting" as Connecting
  state "reconnecting" as Reconnecting
  state "active" as Active
  state "degraded" as Degraded
  state "abandoning" as Abandoning

  [*] --> Connecting
  Connecting --> Active: admitted
  Connecting --> Reconnecting: setup failed
  Reconnecting --> Active: admitted
  Active --> Degraded: qualifying stall
  Degraded --> Active: recovered
  Active --> Abandoning
  Degraded --> Abandoning
  Active --> Reconnecting: carrier failed
  Degraded --> Reconnecting: carrier failed
  Abandoning --> Reconnecting: retry allowed
```

A progress stall qualifies for degradation when only padding awaits a report, a packet is at risk of expiring, or a
useful alternative exists. Progress or a change in these conditions can restore the lane. The
[connection abandonment policy](#connection-abandonment-and-packet-migration) specifies when to close the carrier.

A terminal security, policy, or protocol rejection moves a lane from `connecting`, `reconnecting`, `active`, or
`degraded` to `rejected`. Closing the lane or its containing session moves any nonterminal state to `closed`. Both
terminal states end the current supervisor and never reconnect within that session. A replacement session starts new
supervisors from the complete configured lane set.

An `active` lane is not necessarily scheduling-eligible. Eligibility depends on direction-local primary selection,
retained-store capacity, packet deadlines, and degradation or abandonment. A timing pause independently gates Data
writes.

A lane has a stable lane identifier and a connection generation that starts at 1 and increases within one relay session.
Reconnecting replaces the underlying TCP connection with a new generation. Most frames inherit the generation of their
carrier. Lane progress reports and lane abandonment requests can travel on other lanes, so they explicitly identify the
affected generation. A replacement session resets the generation namespace. Generation values never wrap, and exhausting
the 64-bit space requires replacing the session before that stable lane can reconnect.

For each stable lane identifier, the server accepts only a higher generation. When the admitted generation registers
with the scheduler, it replaces the previous scheduler generation and closes the old carrier. Before discarding the old
scheduler state, the server applies the bounded migration policy to eligible transport packets. The same or a lower
generation is rejected.

An abandoning lane receives no new packets and closes its carrier specifically to discard TCP-buffered data that is no
longer worth waiting for.

The client reconnects a retryable lane after any of these generation-ending conditions:

- Carrier read, write, TLS, or WebSocket operation fails
- Ping timeout occurs
- A carrier write exceeds its operation deadline
- The scheduler abandons a generation whose retained work can no longer arrive usefully
- The peer requests generation-specific lane abandonment

Certificate and protocol failures normally close only the affected lane. A peer can end the session with an
[error disposition](#error) that applies to all lanes.

## Client startup and availability policy

The client validates its complete local configuration before creating any sockets. It requires every lane declaration,
carrier scheme, local UDP listener, target, authentication input, TLS option, proxy selection, and insecure-carrier
opt-in to be valid. A fixed resolution must be a single unbracketed IP without a port or zone, and its URL must contain
a hostname. One invalid declaration makes the invocation fail even when another lane could connect. Repeated identical
declarations are valid and remain independent lanes.

Network reachability is not part of local configuration validation. An unreachable lane does not invalidate another
correctly configured lane.

After validation, the client binds the local UDP listener before dialing carrier lanes. A bind failure is terminal. Once
bound, the listener starts receiving WireGuard datagrams immediately, including while the first carrier is still being
established. These datagrams enter the bounded session ingress queue with deadlines derived from UDP read completion.

### Session bootstrap coordination

Carrier preparation starts concurrently across all configured lanes. Each lane resolves its first hop when needed and
opens a TCP connection. A fixed-resolution lane bypasses DNS and uses the same IP on every reconnect generation. A
`tls://` lane also completes its TLS handshake during preparation. WebSocket lanes using a SOCKS proxy complete tunnel
negotiation during preparation. HTTP Upgrade, HTTPS proxy TLS, HTTP CONNECT negotiation, and any target-side WSS TLS
handshake remain part of authenticated creation or join. One slow or unreachable lane therefore cannot block later
declarations.

The client generates the authentication nonce and Unix timestamp after carrier preparation. It records the monotonic
send time `t1` just before writing a signed raw hello, or when the HTTP transport reports that it has written the
WebSocket Upgrade headers. DNS, connection establishment, proxy negotiation, and TLS setup precede the timing sample.
The client sends `t1` and the response receive time `t4` in its first clock-sync frame.

Local validation enforces the configured per-session lane limit before this concurrent work begins. Carrier preparation
is therefore concurrent across the accepted configuration while remaining bounded by explicit resource policy.

Each prepared lane immediately attempts authenticated session creation, without waiting for another candidate's
admission response. Each candidate independently retries recoverable preparation and creation failures with full-jitter
backoff. Its next attempt does not wait for other candidates to finish, and each attempt receives its own preparation
and admission deadline. The coordinator selects the first successful result and cancels all remaining creation attempts
and retry waits. No candidate sends in-session frames before selection. Only the selected session receives clock sync
and WireGuard data. Slow TLS, proxy negotiation, admission, or target resolution on another candidate cannot delay that
selection or a healthy candidate's retry.

Concurrent admission may temporarily allocate several candidate sessions and target sockets. These allocations count
against the server's existing admission and session limits. A candidate becomes eligible for reconnect retention only
after a lane receives a valid first clock-sync frame. An abandoned unconfirmed creator releases its session immediately
instead of retaining unused target sockets for reconnect grace. Each accepted lane must supply its first clock-sync
frame within the handshake timeout.

Other lanes wait for their canceled candidate attempts to finish, then establish fresh connections and join the selected
session concurrently. Candidate connections are not reused for joins because they may already have sent a creation
request or expired during admission. Cleanup of other candidates does not gate forwarding on the selected lane.
Background ping timers use stable lane-based phase offsets so concurrent lane startup does not create a synchronized
control burst.

### Data-plane activation

WireHop starts useful forwarding as soon as one lane is safely usable. It never waits for every configured lane, a
second lane, a timing interval, or a final connected-lane count.

The initial data-plane gate requires all of the following:

- Complete local validation and a bound local UDP listener
- An authenticated and accepted creator lane
- Successful target authorization, initial server-side resolution, and creation of at least one target UDP socket
- An initial session clock mapping
- One client-to-server clock-sync frame ordered before the first data frame on the creator generation

The server hello with result `SESSION_CREATED` means that authentication, target authorization, initial resolution, and
target socket creation have completed. It includes the timestamps needed for the client to derive the initial session
clock mapping. The client then sends exactly one clock-sync frame as the generation's first in-session frame. Fresh
queued data can follow in the next carrier write. Clock synchronization requires no acknowledgement and adds no extra
round trip before the first data packet.

The successful bootstrap and earliest data-plane activation path is:

```mermaid
sequenceDiagram
  participant C as Client coordinator
  participant A as Creator lane
  participant N as Other lanes
  participant S as Server

  C->>C: Validate, bind UDP, start ingress

  par Winning candidate
    C->>A: Prepare carrier
    A->>S: Signed client hello (CREATE)
    S->>S: Authorize and prepare target
    S-->>A: Signed server hello (SESSION_CREATED)
    A-->>C: Session and clock sample
  and Other candidates
    C->>N: Attempt creation independently
  end

  C->>N: Cancel remaining creation attempts
  C->>C: Install initial clock mapping
  par Activate creator
    C->>A: Register generation
    A->>S: CLOCK_SYNC
    A->>S: DATA
    S->>S: Forward datagram to target
  and Join other lanes
    N->>N: Finish prior attempt and reconnect
    N->>S: Signed client hello (JOIN)
    S-->>N: Signed server hello (LANE_ACCEPTED)
    N->>S: CLOCK_SYNC
  end
```

Other lanes join as they become ready and send a clock-sync frame first on each generation. Their preparation and
admission never gate forwarding on the creator lane. Each accepted generation becomes `active` immediately after this
gate with conservative RTT and delivery-rate estimates. It does not wait for a timing request.

### Availability behavior

Recoverable creation failures retry without an overall startup or recovery deadline. Each lane has at most one creation
attempt in progress. The coordinator aggregates retry warnings through one rate-limited notice, so concurrent failures
do not multiply log volume. The process exits with a nonzero status when local validation fails or all candidates finish
with terminal rejections. Failures identify the configured lane occurrence and declaration that supplied the cause.

After a session has existed, retryable lane failures reconnect independently. If all current generations are down, the
client remains alive while their supervisors retry. The already-bound UDP socket and bounded ingress queue remain in
place. Fresh packets may survive a short outage. Expired packets are discarded on dequeue and reclaimed under capacity
pressure before they can make the queue reject fresh ingress. If the retained session is gone, its replacement uses the
same independent candidate retries without an overall recovery deadline.

A single terminal lane rejection never terminates a client that still has another active or retryable lane. A client
with no remaining lane supervisor exits because the session can no longer make progress. When another lane preserves the
session's viability, the terminal rejection produces one degradation warning for the disabled lane.

### Error classification

Invalid configuration stops startup before any network operation. DNS failures, connection refusal, resets, timeouts,
and unsigned HTTP 408, 429, and 5xx responses are retryable. Socket permission denials, certificate verification
failures, and protocol violations reject the affected lane.

A rejected server hello and an in-session `ERROR` carry the same [error information](#error). The code identifies the
cause. The disposition determines recovery, subject to the client's admission state. Diagnostic text never determines
retry or exit behavior.

- During creation, `RETRY_LANE`, `RETRY_SESSION`, and `SESSION_GONE` retry that candidate with backoff. `REJECT_LANE`
  and `REJECT_SESSION` stop its creation attempts. The client terminates only after every viable candidate fails
  terminally. Once a candidate succeeds, the other configured lanes attempt to join the selected session.
- During a join or after admission, `RETRY_LANE` advances the generation and reconnects with backoff. `REJECT_LANE`
  disables that lane for the rest of the session. `RETRY_SESSION` starts coordinated replacement with backoff.
  `REJECT_SESSION` terminates the client.
- `SESSION_GONE` from a lane that has joined the current session starts coordinated replacement without waiting for
  other supervisors. On a lane's first join it disables only that lane while another supervisor remains. If it is the
  last one, the client replaces the session.

Session replacement evaluates all configured lanes again. If all viable lanes fail terminally, the client requires a
restart after correcting its configuration or remote deployment.

For WebSocket admission, a verified `WireHop-Rejection` header bound to the request takes precedence over the HTTP
status. Missing, malformed, or unverifiable metadata leaves the HTTP status in control. A verified rejection with a
different nonce rejects the lane as an unexpected response. Raw servers return a signed terminal rejection for an
unsupported WireHop version.

### Reconnection policy

Each retryable lane reconnects independently with exponential backoff and full jitter. Backoff is capped and resets only
after the lane remains healthy for a stability interval. Independent jitter prevents all lanes and clients from
reconnecting in synchronized bursts after a shared outage. Whole-session replacement uses the same backoff and
stability-reset rule, so a session that is repeatedly created and immediately invalidated cannot form a tight retry
loop.

When an active lane fails, WireHop immediately removes it from new scheduling decisions, applies the connection
abandonment and packet migration policy when relevant, increments its connection generation, and enters `reconnecting`.
Other active lanes continue forwarding without restarting their carrier connections or session state.

If all lanes fail at runtime but at least one failure remains retryable, the client enters `disconnected` instead of
exiting. The first accepted reconnect refreshes the session clock mapping and passes through the normal data-plane gate.
Later lanes register independently.

## Session lifecycle and recovery

A session binds one local UDP listener and one remote WireGuard target through one or more path groups and lanes. The
server tracks that authenticated session independently from the lifetime of any one lane:

| State | Meaning |
| --- | --- |
| `unconfirmed` | A candidate has prepared its target but no lane has supplied a valid first clock-sync frame |
| `attached` | A confirmed session has a connected lane or an accepted lane reservation is completing |
| `detached` | No lane is connected or completing an accepted reservation, but reconnect grace has not expired |
| `closed` | Session state, credentials, queues, resolver state, and target sockets have been released |

These are server-local session states. The client's `disconnected` availability and each lane's lifecycle are separate
scopes. None is transmitted as a session-state field.

An unconfirmed creator's disconnection or clock-sync timeout releases its session without reconnect grace. Once
confirmed, an unexpected loss of the final lane moves the session to `detached` unless an authenticated join has
reserved lane capacity and is still completing. The server starts a bounded reconnect grace timer only after both active
lanes and accepted reservations reach zero. During that grace period it retains:

- Session identifier and ephemeral session secret
- Logical target, last successful DNS candidates, WireGuard index affinity, and per-family UDP sockets
- Path groups, stable lane identifiers, and highest accepted connection generations
- Direction-local packet ID, deduplication, and clock-mapping state
- Bounded session ingress queued from the target UDP sockets

Detached state does not suspend packet deadlines or queue limits. Retained packets and target replies continue to expire
and are dropped when they cannot be delivered usefully. A one-shot ingress expiry timer releases expired payloads and
their aggregate reservation even when no lane reconnects. The scheduler parks its periodic deadline-risk checks when no
pending or retained lane work needs them.

The client retains the session identifier, secret, path groups, lane generations, and direction-local packet ID,
deduplication, and clock-mapping state while it is `disconnected`. A reconnecting lane first attempts a normal
authenticated join with its next generation. A successful join returns the server session to `attached` without
replacing the target endpoint or resetting direction-local packet ID state.

The first successful join preserves the old session and activates through the clock-sync gate. A `SESSION_GONE` response
on a previously admitted lane invalidates that shared session. The same response on a first join cannot invalidate a
session while another lane supervisor remains. The client discards an invalidated session's credentials and creates one
replacement through the normal candidate-selection bootstrap. It reuses the configured lane and path group identifiers
but resets the generation, packet ID, deduplication, and clock-mapping namespaces.

A `RETRY_SESSION` error or local exhaustion of a session counter enters the same replacement path after bounded backoff.
Initial and replacement creation use independent candidate retries with bounded connection and handshake deadlines. A
permanent credential, certificate, protocol, or policy rejection still terminates the affected lane or complete client
according to the [error classification](#error-classification).

The scheduler returns any currently held control packet and preempted transport packet to the bounded ingress queue only
while each packet remains fresh and queue capacity is still available. Packets already admitted to an old lane
transmission store are not carried into the replacement session. Removing an old generation may apply its normal
one-time migration to another lane in the old session, but the replacement session never retransmits that packet.

The server closes the session when it parses `CLOSE_SESSION` or a session-ending `ERROR` on a current generation, a
session worker fails permanently, or reconnect grace expires. A concurrent write failure does not override a terminal
frame the reader parses while the generation is still current.

The server closes every remaining member lane, clears its stored session secret, and releases target resolver state, UDP
sockets, and retained packet state.

The client allows up to 200 milliseconds for the local `CLOSE_SESSION` write before closing its lanes in parallel.
Neither a successful write nor a [WebSocket closing handshake](#carrier-teardown) confirms that the server parsed
`CLOSE_SESSION`. If the final lane disconnects before the server processes the close, the usual reconnect grace rules
apply.

The default reconnect grace is 2 minutes, starting when the final active lane and accepted reservation disappear.
Attached, detached, and in-progress sessions share the same global session limit. At capacity, authenticated creation
may evict the oldest detached session. Attached lanes and accepted join reservations are protected. Grace is therefore
bounded best-effort retention rather than a guaranteed reservation. A join checks its protocol-clock grace deadline even
when a sleeping server's ordinary timer has not fired yet.

## Multipath scheduling

The scheduler keeps one transport primary per session direction. It discovers capacity with bounded padding instead of
relying on inner traffic to saturate every path. A healthy full primary waits for space rather than spilling unique
transport packets onto another path with a different arrival time. Handshake and cookie packets retain their separate
policy of at most two copies, preferring distinct path groups.

The scheduler handles already available ingress in bounded work batches of at most 16 packet attempts. Every attempt
reads the current protocol clock and preserves control preemption and cancellation checks. Waiting scheduler events or
measurement changes end the batch at a packet boundary. A fresh clock reading that observes at least 1 millisecond of
elapsed work also ends the batch before another attempt. An individual lock wait can exceed that interval. Queue expiry,
abandonment timers, capacity padding, and the full wake selection run between batches. Idle timers are established
before extending the first active batch. This adds no packet-formation delay or private prefetched packet queue.

### Primary selection

Each usable lane direction maintains its smoothed RTT, minimum RTT, delivery rate, feedback return delay, and queued and
retained encoded bytes. Observations and preferred-lane state are direction-local. The shared session clock mapping does
not merge their capacity estimates.

The scheduler reuses registered transport-lane membership between registration and removal events. The list holds live
lane references, so each packet still observes current timing, rates, health, and store admission. Generation changes
invalidate membership and release retired references from both transport membership and control-order scratch storage.
Scheduler shutdown clears both order buffers as well.

For a frame of size `F`, the scheduler predicts delivery from the bytes ahead of that frame in carrier order.

```text
queued_time = (unsent_bytes + F) / delivery_rate
retained_time = (retained_bytes + F) / delivery_rate
feedback_delay = report_delay + feedback_carrier_minimum_rtt / 2
predicted_delay = max(smoothed_rtt / 2 + queued_time, max(0, retained_time - feedback_delay))
```

For transport, `unsent_bytes` includes both queued priority classes and any queued padding. For a handshake or cookie,
only earlier queued WireGuard controls precede the new frame. In both cases, `retained_bytes` adds all committed bytes
awaiting feedback, including committed padding. The store checks admission and reads these counts under one lock. All
queued and committed work still counts against hard packet and byte limits.

At startup or after a primary fails, the scheduler selects the healthy lane with the lowest RTT and breaks ties by
stable lane ID. Temporarily full lanes remain eligible for this choice. A measured alternative can replace a healthy
primary when its delivery rate exceeds the primary estimate by more than 25 percent, its store admits ordinary
transport, and it can meet the current packet deadline. If the gap since the previous successful assignment of new
nonempty transport data exceeds this frame's serialization time at the primary's estimated rate, promotion additionally
requires strictly earlier predicted completion. The same applies before any useful assignment. Otherwise capacity
promotion can proceed immediately, preserving bulk startup without waiting for a large incumbent queue. Each prediction
uses that lane's actual backlog, without moving the old primary's retained work into the alternative's score.

The assignment-gap signal is direction-local and can classify finite bursts and mixed packet sizes as continuous
offering. A change from an existing primary holds that choice for at least two seconds and four estimated RTTs, capped
at eight seconds. The first assignment does not delay a proven capacity improvement. This hold does not suppress failure
recovery. A healthy transport primary retains ownership until actual packet expiry instead of discarding or redirecting
a live packet solely because its current delivery prediction exceeds the remaining lifetime. Startup and recovery from a
missing, degraded, or abandoning primary can still use unmeasured lanes.

A primary at its hard memory limit retains the pending ingress item until feedback, expiry, or a lifecycle transition
permits another decision. WireGuard controls can still preempt that pending transport item. An empty 32-byte WireGuard
keepalive uses predicted delivery before a primary exists and leaves the first primary choice to nonempty data. Once a
primary exists, keepalives follow ordinary transport selection. Neither a keepalive nor moving previously queued work to
another lane refreshes the time of the last new transport payload.

### Delivery rate estimation

Each committed transmission records its send time, send-interval anchor, and the preceding cumulative delivered byte
count and time. Valid feedback samples the bytes since that anchor over the longer corresponding send and feedback
interval. New flights exclude idle time. Samples need positive delivered bytes and an interval no shorter than one
millisecond. The first capacity sample additionally requires 4 KiB. Isolated handshake, keepalive, and small transport
frames therefore retain the provisional estimate and startup credit. Once capacity is measured, smaller positive samples
remain eligible to recover capacity. Applying the byte floor after initialization would reject every observation from a
small flight indefinitely, including continuously queued traffic and repeated partial acknowledgments. This
qualification is separate from cumulative real-transport proof for abandonment. The data lane's Ping RTT does not bound
a sample because feedback can return over another carrier. The interval includes the newly acknowledged transmission's
actual feedback latency and is bounded by its corresponding send interval. The estimate uses the maximum of the last
five accepted samples that are younger than the greater of one second or four minimum RTTs. Smoothed RTT supplies the
fallback before a minimum exists. An accepted increase or decrease replaces the estimate directly without another
smoothing stage.

The writer records whether a batch is application-limited when it commits the batch to the carrier. It counts queued and
committed but unreported work together. Retaining at least half the hard packet limit or half the current estimated byte
window signals pressure. Committing padding under a smaller startup window also signals pressure, even if the writer
takes the first probe before the scheduler queues the rest. This lets slower follow-up probes correct an optimistic
first sample. Merely queuing a probe does not change the threshold for an ordinary batch. A nonempty queue below both
thresholds can still be a finite burst that spans several writer batches. In the absence of pressure, the cumulative
sent-packet counter extends the application-limited flight marker.

Subsequent batches retain that marker until feedback has reported the entire limited flight. Every batch entry carries
the same captured state, so partial reports and later queue arrivals cannot reclassify it. The estimated sampling window
is published after rate, feedback delay, and timing updates. Lower or equal application-limited samples neither reduce
measured capacity nor evict its history. Higher samples remain useful evidence. The first valid sample replaces the
provisional 1 MB/s estimate, including when it is lower. Duplicate, stale, and invalid reports do not alter the sampling
anchors. Earlier receive timestamps release valid prefixes without moving the time anchor backwards.

A timing pause also interrupts application supply. Pausing ingress admission marks every outstanding committed
descriptor as application-limited, including reports that arrive after resumption. Feedback draining the old constrained
prefix can still prove progress and higher capacity, but cannot lower capacity or evict an aged peak while supply is
intentionally interrupted. When ingress admission resumes, the existing limited-flight marker advances to the next
cumulative packet number, saturating at the counter limit. All descriptors committed before the first post-resume
acknowledgment capture limited provenance even when queued demand fills the window. A late pre-pause acknowledgment
cannot reach that boundary. The first acknowledgment covering resumed Data permits later constrained commits to measure
capacity loss, while previously committed descriptors retain their captured provenance. Repeated cleanup without another
pause does not rearm the marker. This prevents early partial feedback from treating an intentionally restarted flight as
evidence of lower capacity.

### Capacity discovery

A session with at least two healthy distinct path groups becomes eligible for bounded discovery at admission without
waiting for real transport traffic. Active or pending timing drains defer fresh discovery, and useful traffic keeps
scheduling priority. After admitting a useful packet, the scheduler serves already-waiting ingress and any preempted
normal packet before adding padding. A blocked useful packet still permits bounded discovery on other paths. This
ordering does not cover concurrent arrivals after the queue check or guarantee discovery progress while continuously
supplied useful traffic keeps fitting. An active discovery period continues within its original deadline and byte cap
after primary promotion. Later periods start only on alternatives. Discovery uses the reserved zero-ID Data form
described below, so padding cannot reach UDP or alter relay deduplication. It shares the ordinary writer, transmission
store, process retention budget, cumulative feedback, and rate estimator.

Before starting a new period, the scheduler selects one representative per path group. The healthy transport primary
takes precedence, followed by an active discovery period, then lower RTT and stable lane ID. A representative that runs
out of credit or temporarily stalls retains its period until the period ends or the generation is abandoned. If feedback
restores progress, it can resume without overlapping a second period on a sibling lane.

Each discovery period lasts four seconds or eight estimated RTTs, capped at eight seconds. Every period receives a 2 MiB
baseline allowance. At most one active period per session direction can instead receive enough encoded padding to sample
four feedback cycles at the incumbent's promotion threshold, bounded by the greater of 2 MiB or that lane's hard store
byte limit. The allowance is captured only after its first frame enters the store and cannot change during that period,
even when the incumbent or its rate changes. The scheduler rotates this larger allowance among eligible lanes
independently of the order in which it sends padding batches. Equal-sized bursts ending on the same lane therefore
cannot give one lane the larger allowance every period.

A lane with unknown capacity retains at most one unreported 4096-byte sample frame within the 16 KiB startup window. A
measured path with less than half a probe frame per unloaded feedback cycle also keeps at most one unreported probe.

The first sample can pass through a full token bucket much faster than the sustained rate of a shared link. Until the
peer reports parsing 16 KiB of Data on this generation, a measured path eligible for multiple probes limits padding
credit to the remaining bytes of that startup window, rounded up to at least one whole probe. For example, after the
first 4096-byte probe, at most three more fit before feedback completes the window. Ordinary Data keeps its normal
credit. Both useful Data and padding count toward the reported prefix.

After startup, measured paths eligible for multiple probes use eight feedback cycles plus one real-data sampling
allowance while no real packet is pending. With no useful packet pending, measured padding credit fits at least one
complete encoded probe, subject to the hard byte limit. This prevents a small estimate from disabling further discovery.

When a packet is waiting, each new probe must fit the lane's normal window while leaving one slot and room for the
packet's maximum encoded size. This reservation reduces normal credit before the separate startup padding cap applies.
Ingress already accounts for the packet and its payload in the shared retention budget. Probe admission leaves 19 bytes
free in that budget for the largest possible framing overhead. Other sessions can use those bytes after the check.
Already queued padding keeps its writer credit.

A round-robin lane cursor prevents one path from monopolizing discovery work. A path group can start another period 30
seconds after its preceding period ends. A change of primary starts a 30-second cooldown on both the old and new primary
groups without shortening an existing cooldown or interrupting an active period. Abandoning the primary immediately
releases its preference and hold and starts the cooldown for its group, even if removal happens later. Direct removal or
replacement of the primary has the same effect.

All registered lanes in a group share the next eligible time. A late join inherits that time from a sibling, so a new
RTT winner cannot restart discovery on an idle path. The cooldown ends with the last registered generation in the group.
Measurements and active periods remain generation-local. When all healthy lanes share a group, discovery sends no
padding. Idle siblings can remain unmeasured until useful traffic or failover reaches them.

After cooldown, a new period requires a successful assignment of fresh nonempty transport data in that direction within
the last second. To keep isolated packets from triggering large samples, the scheduler also checks the volume of such
traffic. It counts encoded frame bytes in consecutive one-second samples. The first assignment after a sample expires
starts the next sample. The latest sample must reach the primary's ordinary unsent budget of 50 milliseconds at its
estimated rate, with a 16 KiB floor and a 2 MiB cap. Without a primary, the threshold is 16 KiB. A blocked ingress
packet waives the volume threshold so a slow primary can still discover faster alternatives. The recent assignment
requirement still applies.

Padding deadlines do not themselves justify generation abandonment. Padding bytes still count in the carrier prefix
preceding any useful datagram. Stalled probe-only progress can temporarily degrade a lane so it cannot block initial
traffic on a healthy alternative. It does not abandon the generation, and validated progress restores eligibility.

### Return delay and RTT estimation

Each feedback event identifies its incoming carrier separately from the generation whose progress it reports. Return
correction combines report-construction delay with the incoming carrier's minimum observed half RTT. Duplicate and
wholly stale reports preserve that correction.

Timing requests remain small liveness and clock-mapping messages. They do not estimate capacity. First timing requests
are phase-spread across the first quarter of the active interval, and idle timing backs off to 15 seconds. Admission's
four timestamps initialize RTT without an extra exchange. The first usable timing sample replaces 100 ms directly, and
later ordinary RTT samples use a seven-to-one moving average. A successful drained refresh replaces the minimum while
preserving the operating average unless the new minimum is higher.

This policy favors stable bulk throughput after capacity discovery. It does not guarantee capacity aggregation, optimal
interactive latency, or fairness between independent kernel TCP connections. A capacity change can temporarily stale an
estimate, and a primary change can still reorder in-flight packets. Different path groups can share a physical
bottleneck. WireHop cannot infer inner flow semantics from encrypted WireGuard transport packets.

## Packet delivery policy

### Packet duplication policy

WireHop duplicates selected handshake and cookie packets rather than every packet. Proactively duplicating transport
data would waste bandwidth, compete at a shared bottleneck, and make congestion worse.

Handshake initiations, handshake responses, and cookie replies use up to two lanes that can meet the deadline. The first
copy uses the eligible lane with the earliest predicted arrival. The second copy prefers an eligible lane in another
path group. When none is available, it uses the next eligible independent lane in the same group so one TCP stream stall
does not delay both copies. An unexpired transport packet may migrate once when its lane degrades or its connection
generation ends.

### UDP delivery and deduplication

The receiver deduplicates direction-local packet IDs before writing to its WireGuard-facing UDP socket. The same
mechanism suppresses proactive control-packet copies, uncertain copies caused by delayed reports, and transport packets
migrated from an abandoned connection.

Each session direction serializes writes to its UDP socket. This preserves the per-operation write deadline because Go
socket deadlines are connection-wide, while the kernel would serialize writes to the same socket in any case. A packet
waiting for the write slot is checked against the latest clock mapping again before delivery.

Packet deadlines govern eligibility at the start of a UDP batch submission. Every new increasing-ID run and retry after
a partial per-datagram failure rechecks the remaining packets against the protocol clock. The independent 1-second UDP
operation deadline bounds local submission and is also capped by the caller's deadline. Packet lifetime is not a
guarantee that submission or remote delivery completes before the mapped packet deadline.

Deduplication uses a bounded direction-local sliding window. Its size must cover the configured reordering and migration
budgets. A packet ID enters the window only after its UDP write completes successfully. A failed write leaves that
packet ID available to a waiting duplicate or later migrated copy and cannot advance the retained window. Packets older
than the retained window are dropped rather than causing unbounded identifier history.

WireGuard itself can handle duplicate packets, but WireHop suppresses unnecessary duplicates to reduce load and noise.

WireHop's packet-ID window is independent from WireGuard's encrypted transport counter window. Successful relay UDP
submission cannot prevent WireGuard from rejecting a packet that arrives too far behind newer authenticated counters,
even when the relay deadline remains valid. A larger relay retention or deduplication budget therefore does not widen
WireGuard's tolerance for cross-path reordering. The kernel receiver enforces this in its
[counter validation](https://git.zx2c4.com/wireguard-linux/tree/drivers/net/wireguard/receive.c).

### Reordering policy

WireHop deduplicates packet IDs and forwards packets through a shared UDP write serializer without a global reorder
buffer. Enforcing packet ID order would let one slow lane delay fresher packets from faster lanes and recreate
head-of-line blocking.

Transport data may therefore reach the WireGuard endpoint out of order. Capacity-based primary selection and its bounded
hold interval limit unnecessary reordering, especially when WireGuard carries TCP, without changing UDP delivery
semantics. Control duplication and deadline-risk recovery can still use other lanes.

### Reliability policy

Each carrier provides reliable, ordered delivery within one TCP connection. WireHop preserves WireGuard's datagram
semantics across connections. A second retransmission loop at the relay could delay fresh packets behind stale data and
compete with recovery in both the carrier and any inner TCP streams.

Carrier recovery and inner TCP recovery have independent state. Restoring an outer stream cannot reset an inner TCP
sender's retransmission timer. Severe delay or loss can leave that sender waiting in retransmission backoff after the
carrier is usable again. Packet expiry bounds retained encrypted work without promising immediate inner-flow recovery.

Lane progress reports acknowledge parsing at the peer. A changed delivery snapshot remains eligible for later report
intervals until a carrier write completes. Carrier admission and failed lanes follow their own retry and reconnect
policies. Other individual in-session control frames are best-effort and are not covered by a general control-message
retransmission service. An unexpired transport packet may [migrate once](#connection-abandonment-and-packet-migration)
to another lane. Delivery remains best effort.

## Queue and deadline policy

Each direction has a bounded session ingress queue before lane assignment, and each lane has a bounded transmission
store after assignment. The client session ingress queue also holds datagrams received while the client is `starting` or
`disconnected`. It remains bounded by bytes, packets, and packet deadlines throughout startup and runtime outages. A
shared process budget additionally caps retained packets and bytes across ingress queues, scheduler-held work, and
transmission stores, so opening more sessions or lanes cannot multiply retained packet memory without bound. A packet is
charged at its payload size in ingress and at its complete encoded Data-frame size after lane assignment. Moving a
packet between those states transfers and resizes the same reservation without an unaccounted gap.

### Ingress admission and congestion control

The default ingress packet limit lets MTU-sized bursts use the byte budget while bounding small-packet occupancy. Short
bursts can follow compressed TCP acknowledgments when path RTT falls, so packet headroom matters even when the average
offered rate fits the path. Queue byte limits, aggregate retention, and packet deadlines still bound that headroom. A
larger packet limit can retain more payload within those bounds.

Ingress also records each packet's protocol-clock read-completion time. When a healthy lane can accept transport, the
scheduler signals persistent congestion by discarding selected normal packets before assigning packet IDs. Its delay
controller uses the sustained-delay and inverse-square-root principles of
[CoDel](https://www.rfc-editor.org/rfc/rfc8289). The delay target covers one unloaded feedback cycle and two
maximum-observed frame serialization times at that lane's estimated rate. A feedback-sized burst can therefore drain
without being classified as persistent congestion. The observation interval covers at least 100 ms, the complete
committed-flight feedback horizon, two operating RTTs, and two delay targets. A recent larger RTT sample also extends
the interval. This allows a normal feedback flight to drain before a startup burst can cause repeated congestion
signals.

Serving a short burst can take a full interval even when arrivals have stopped. Before the first signal the controller
also checks that the arrival times of successive queue heads span an interval. A head delayed by less than one feedback
cycle at the smoothed RTT restarts this span, so two bursts separated by a shallow queue cannot look like one deep
queue. The arrival check expires after two intervals above the unloaded target. Both limits use the shorter of the
initial and current observation intervals. The full current interval of service above the target still applies.

At each discard the controller estimates when the sender's response could reach the queue head. It adds the current
ingress delay to one feedback cycle at the larger of the smoothed and latest RTTs. The base interval for the next signal
is the maximum of this estimate and the observation intervals at the discard and at the current dequeue. Spacing starts
at the actual discard, so a delayed dequeue cannot accumulate missed signals.

Only packets that arrived at least one feedback cycle after the last discard can reflect the sender's response. This
check uses the longer of the previous and current feedback estimates. A shrinking queue can bring these arrivals to the
head early. If the head's delay has fallen by at least one current delay target since the last discard, the controller
waits the full base interval. Otherwise, for arrivals after the feedback cycle, it divides the base interval by the
square root of the number of discards in the current episode. Older packets still require the full interval.

Transient compressed-acknowledgment bursts retain the physical queue headroom, while responsive inner transports receive
congestion signals instead of filling the entire allowance indefinitely. At least one maximum-observed frame or 4 KiB of
remaining ingress backlog is preserved, whichever is larger.

A fresh queue head, drained backlog, or service interruption longer than the interval restarts observation and clears
acceleration. The sender still gets the full feedback interval for the last discard on that generation. A change of lane
or generation clears all history. Coordinated timing pauses reset the controller and suspend its decisions. WireGuard
handshakes and cookies retain control priority. Initial empty keepalives also bypass congestion dropping. Physical
limits and deadline expiry still apply during outages. This controller preserves FIFO order and does not inspect inner
flow headers, mark ECN, or provide per-flow fairness. It cannot remove earlier kernel UDP receive queueing or data
already committed to an outer carrier.

Ingress admits a batch prefix under one queue lock and samples its deadline clock once. After admitting one packet
individually, it can reserve shared capacity for up to 16 subsequent fresh, unreserved normal packets together. A
sampled remaining-capacity hint bounds each group, and an atomic reservation still enforces both aggregate limits. Every
accepted packet retains its own reservation. A failed group reservation falls back to individual admission, preserving
partial acceptance, expired-capacity reclamation, and control preemption without scanning ahead on an initial rejection.

Scheduler maintenance retries a held ingress packet when another session releases shared retention through feedback,
queued expiry, or generation drain. This does not require new ingress or local lane progress. A lane whose hard byte
limit cannot fit a capacity probe can still forward ordinary frames that fit. A normal packet held behind a preempting
control keeps its own expiry check, so a later control deadline cannot prolong its payload or budget retention.

### Per-lane write queues

Ordinary transport admission additionally bounds each lane's unsent encoded bytes to the larger of 16 KiB and 50
milliseconds at its current parsing-delivery rate estimate. The check observes hard retained capacity and queued bytes
under the same store mutex. Committed but unreported bytes do not consume this queued budget. An empty queued prefix can
admit one larger valid datagram when the hard limits permit it, preventing a large legal packet from waiting forever for
a budget smaller than its own size. A lower estimate stops further admission until queued work drains. It does not
discard work already admitted, and the estimated-rate budget is not a latency guarantee.

A healthy primary retains its assignment when this budget fills, including the lowest-delay startup choice while its
discovery data drains. Predicted fallback selection filters candidates by queued admission before ranking them, so an
inadmissible score winner cannot hide another eligible fallback lane. WireGuard controls retain hard-capacity admission
and priority. Capacity padding and bounded lifecycle recovery retain their existing independent limits and can
temporarily exceed the ordinary queued budget. The ingress queue keeps its original burst headroom and aggregate
retention accounting.

When the queued-byte budget blocks admission, local commitment, queued expiry, or retained-capacity release publishes
one coalesced session wake. The scheduler retries held ingress without fabricating a lane progress report or waiting for
the maintenance timer. The notification never blocks a carrier writer and carries no generation state or feedback
credit. A stale wake only causes the scheduler to reconsider its current lanes. Committed-flight credit is still
released only by a valid parsing report or complete generation drain.

### Packet deadlines

Each packet carries an absolute deadline in the sender's process-relative monotonic clock. Runtime calculations use
microseconds. The wire deadline rounds up to milliseconds, extending it by at most 999 microseconds. The sender computes
the initial deadline at UDP ingress from the packet-class lifetime, rounded up to whole microseconds. Ingress rejects an
absolute deadline above the largest representable millisecond timestamp before admitting any prepared batch. Queueing
and scheduling use the same deadline and clock through a local time representation. The receiver maps the protocol
deadline into its own protocol clock and drops the packet only when the complete clock-uncertainty interval proves that
the deadline has expired.

The wire protocol permits at most five minutes of packet lifetime. A receiver rejects a deadline when its earliest
plausible mapped value is more than five minutes plus the 999-microsecond rounding allowance in the future. A deadline
that cannot be translated without timestamp overflow is also a protocol violation. Expired but otherwise valid data is
silently dropped after being counted as parsed carrier progress.

### Transmission storage and feedback

Each lane direction has one bounded transmission store for queued and sent-but-unreported data. Retention preserves the
packet metadata and payload needed for possible migration. A queued entry that expires before entering carrier order is
reclaimed when it reaches the write-order head, under capacity pressure, or by periodic scheduler maintenance. A sent
entry cannot be removed from the middle of an ordered TCP stream. Its deadline does not prove that the carrier has
failed: the peer may already have delivered it while a parsing report is returning. Maintenance releases its expired
payload reference while preserving its packet kind, original payload size, delivery snapshot, and exact ordered
accounting. The descriptor remains charged against the store's packet and byte limits until parsing is reported or the
generation closes. Returned buffers can be reused or collected after all other owners release them. This does not
discard bytes already buffered in TCP or TLS.

Before exposing any bytes to a potentially partial carrier write, the writer moves the complete batch into the sent
prefix. The active write holds an independent packet-buffer reference until encoding and carrier I/O finish, so draining
an abandoned generation cannot recycle payload memory still in use. Neither the ownership transition nor local write
success releases retained capacity.

Queued expiry reclaims its retained capacity. Once an entry enters the sent prefix, only a valid cumulative lane
progress report or complete generation drain can release its retained capacity. The transmission store is therefore also
a per-lane feedback window. Sustainable throughput is bounded by that packet and byte window divided by the report
return time. Reports trigger at 256 Data frames or 256 KiB, with an adaptive interval bounded by 25 milliseconds. Report
workers use one-shot timers only while progress or a retry remains pending.

The default hard limits are 65,536 packets and 32 MiB per lane direction. These limits bound queued and committed memory
together. A separate byte window limits the committed but unreported prefix, starting at 16 KiB. Once capacity is
observed, this window covers four feedback cycles plus 4 KiB, with a 4 KiB floor and the configured hard byte limit as
its ceiling. A cycle is the larger of minimum RTT and half minimum RTT plus feedback return delay, with 25 milliseconds
of reporting headroom. Ordinary timing samples can only lower the minimum. Raising it requires the coordinated drain
described below, so passive sample expiry cannot increase the window from its own queued Data. Ordinary transport can
remain queued within its admission budget while committed credit is exhausted. A window reduction below the current
flight stops new commitments without discarding queued work or sent descriptors. The writer checks credit for each frame
under the same mutex used for cumulative progress and window publication. An empty committed prefix can send one larger
datagram when the hard limits permit it. Progress, window updates, queued expiry, and pause completion wake a waiting
writer without a polling loop. Ordinary Data and WireGuard controls share normal credit. Padding uses its existing
discovery allowance, and all types count against the same committed prefix. The packet ceiling protects small-packet
workloads, and the shared process budget also charges every padding transmission.

Coordinated RTT calibration first stops new ingress admission and drains the finite accepted work before closing Data
gates. During that drain, each store captures temporary credit for four feedback cycles using the greatest of its lane's
validated minimum, operating RTT, and latest observed RTT. The same capacity estimate, sampling allowance, and hard byte
ceiling apply. This prevents a stale low-RTT window from trapping the accepted cut while calibration waits for its
completion. Later timing or lane progress reports can increase this credit until the Data gate closes, including when a
peer requests calibration before the local RTT observation arrives. This also lets queued padding ahead of application
Data finish without blocking the cut. Ordinary and discovery window settings retain their values, and the temporary
credit does not validate a higher propagation minimum. Closing the Data gate prevents its further use, and completing or
expiring the operation clears it. All drain samples retain application-limited provenance.

### Expiry and memory reclamation

An emptied transmission deque retains at most 512 metadata slots. This accommodates one 256-packet report batch plus
in-flight progress without repeated allocation and copying under steady traffic. Larger historical capacities still
shrink as occupancy falls. Retained metadata is separate from the charged packet payload and frame bytes.

Actual deadlines remain authoritative for transport retained on a healthy primary. Delivery prediction still guides
control selection, initial keepalives, capacity promotion, and failure recovery. Keeping a live transport packet can
retain work that later expires, but avoids treating a temporarily depressed delivery estimate as certain packet loss.

Each queued priority deque and the sent-payload deque maintains a conservative earliest-deadline bound to skip expiry
scans before any retained entry or payload can have expired. Partial dequeues may leave an earlier stale bound, which a
due scan refreshes. Appending migrated work lowers the bound when its deadline precedes newer queued entries. A sent
prefix with every payload released clears its bound on the due scan, and appending new sent payloads rearms it even
while old descriptors remain.

The ingress expiry timer derives its next wakeup from the two priority bounds. Within each ingress or unsent lane queue,
packets with a common lifetime normally expire in arrival order. Reclaiming the expired prefix then stops at the first
live packet. An earlier deadline appended behind later work marks that deque for a full scan when due. The scan
preserves FIFO order, releases every expired packet, and detects when the survivors are ordered again.

Complete deadline-risk traversal is reserved for lanes whose outstanding carrier progress has exceeded the path-aware
stall guard. Scheduler maintenance still reclaims overdue unsent work on progressing lanes.

Before rejecting fresh ingress for local or shared retention pressure, the queue reclaims its expired entries. A fresh
control packet may evict the oldest unassigned transport packet to obtain local or shared capacity, or preempt one
not-yet-assigned transport packet held by the scheduler. A lane transmission store never evicts admitted work for a
newer packet.

## Connection abandonment and packet migration

TCP cannot remove one stale application frame after its bytes have entered the stream. When a lost TCP segment blocks
the stream, the only way to discard all bytes trapped behind that loss is to close the carrier connection.

WireHop first requires cumulative parsing progress to stall for a path-aware guard. The guard is the greater of 250
milliseconds or the longer of two estimated feedback cycles and serialization of a 16 KiB startup flight, plus two lane
progress report intervals and serialization of the first unreported frame. A feedback cycle is the greater of the lane
RTT or half its RTT plus the observed report return delay. This calculation uses the greater of the operating average
and the latest RTT, so a fresh delay increase does not look stalled while the average catches up. Including the flight
time protects healthy low-rate carriers even when their first unreported frame is small. Sent-but-unreported packets may
already be at their destination, so their age alone cannot establish a stall. A valid advancing report immediately
restores scheduling.

When progress stalls on an unreported prefix containing only padding, the lane becomes `degraded`. Queued transport
packets can move to a healthy lane even if neither lane has a measured delivery rate. Padding alone cannot justify
abandoning the generation.

When the unreported prefix includes a WireGuard packet, a stalled lane becomes `degraded` if retained work is at
deadline risk or a useful recovery alternative exists. Prediction follows the sent FIFO, queued WireGuard control
packets, and queued WireGuard transport packets in transmission-store order. Bytes ordered after a frame cannot make
that earlier frame appear late. Risk is recomputed during periodic scans and queued expiry.

Maintenance also transfers useful unsent transport from a degraded lane to one eligible alternative without waiting for
new ingress. An unmeasured alternative may receive this work, as it may receive ordinary failover traffic. Transfer
preserves the original packet ID, deadline, payload ownership, and aggregate retention charge. It consumes the same
single migration allowance as generation removal. Committed frames, controls, and padding remain on the original lane,
which stays connected for its existing traffic in both directions.

The transfer holds both stores' mutexes, enforces destination hard capacity and each packet's predicted deadline, and
preserves the relative order of both transferred and remaining entries. Only the serialized scheduler transfers between
stores. It changes neither store's cumulative sent or reported counters. Both writers receive a retry notification when
queued work remains. A partial transfer is reconsidered on later maintenance ticks. The preferred lane changes only
after successfully transferring work from that preferred lane.

The progress guard starts no earlier than the first outstanding carrier write. Fully reporting that sent prefix resets
the outstanding interval. Time spent idle or holding only queued work cannot make the next fresh burst appear stalled.

When a maintenance tick competes with queued feedback, the scheduler processes the events already queued at the start of
the check in arrival order. This lets valid progress prevent a false stall while preserving generation changes and
report validation. New arrivals cannot keep extending the check.

WireHop considers abandoning a stalled generation only when its unreported prefix includes a WireGuard packet and an
eligible alternative predicts delivery within both the remaining lifetime of the earliest unexpired, unmigrated
transport packet and the observed stall duration. A stall already spans at least one progress guard. The alternative
must not itself have stalled outstanding progress. Its prediction uses a frame of the same encoded size as the earliest
future-deadline unmigrated transport frame. Recovery checks every healthy lane with capacity. Stalled higher-ranked
members cannot exclude a healthy third or fourth lane in the same path group. Expired sent entries retain their
accounting and no longer block recovery of later useful entries.

Both the source and alternative must have measured delivery rates before this prediction can justify abandonment. A
provisional rate does not establish that either path can deliver faster. A padding-only estimate can divert new work but
cannot justify closing the old generation. Before proactive abandonment, an eligible alternative must cumulatively
report parsing at least 4 KiB of actual transport payload. Controls and padding do not count. This bounded counter
saturates at 4 KiB and introduces no wire field. This avoids reconnect churn when several newly admitted lanes share a
low-rate bottleneck. Capacity observation does not gate initial forwarding or generation removal after an actual carrier
failure.

This decision does not depend on the stalled lane's previous capacity estimate predicting imminent expiry. Otherwise,
deadline risk and a slower alternative's salvage window may never overlap. Abandonment permits future traffic and
eligible migrations to continue immediately, but does not make an otherwise unduplicated control frame migratable. Other
generations remain subject to their independent ping and carrier write budgets.

The abandonment sequence is:

1. Stop assigning new packets to the affected lane generation
2. Attempt to queue an `ABANDON_LANE` frame on another connected lane, preferring the earliest predicted delivery
3. Close the affected carrier connection without waiting for its outstanding bytes to drain
4. Drain queued and sent-but-unreported state from the abandoned generation
5. Requeue retained transport packets only when they are unexpired, have not migrated before, and can still meet their
   deadline on an eligible lane
6. Process eligible migrations by earliest deadline first
7. Preserve the direction-local packet ID on the migrated copy
8. Enter per-lane reconnect backoff, then start a replacement carrier connection with the next generation

Closing one full-duplex TCP connection affects both directions. The `ABANDON_LANE` frame identifies the lane and
generation so both peers stop using it, process their own retained outbound packets, and ignore late state updates. If
the control frame cannot be delivered, connection closure triggers the same generation-specific cleanup.

Each transport packet can migrate at most once. Migration is opportunistic and deadline-bound. It does not promise
delivery, wait for an acknowledgment, retry repeatedly, or retain expired data. Delayed lane progress reports can cause
a packet already parsed by the peer to be migrated conservatively, so direction-local packet deduplication remains
mandatory.

Generation removal and replacement check current parsing progress as well as cached degradation state when selecting a
migration destination. They reclaim queued expiry before checking destination capacity and exclude independently stalled
outstanding work. A removal processed before the next maintenance tick cannot spend a packet's single migration attempt
on a generation already stalled beyond its progress guard.

## Authentication model

WireHop authenticates every lane with HMAC-SHA256, regardless of carrier. A long-term token signs session creation. The
server then issues a 128-bit random session identifier and a 256-bit random ephemeral session secret, which signs
additional and reconnecting lane requests. Each request authenticates the protocol version, operation, target or session
identifier, lane, generation, path group, nonce, and Unix timestamp. WebSocket admission also binds the HTTP method and
exact escaped path.

The server keeps both session values valid while the session is attached or detached within its reconnect grace period.
It invalidates them when the session closes and never writes the secret to logs.

The long-term token is a nonempty HMAC key of at most 4096 bytes. It has no wire character grammar because admission
requests transmit only the authentication tag. Both endpoints must use exactly the same key bytes. Deployments should
generate a high-entropy random value rather than a human password.

All carriers use the same signed [server hello](#admission-messages). The long-term token authenticates creation
responses. A retained session's secret authenticates its join responses. When a session is absent, the server uses the
long-term token to sign the rejection. On a join, the client accepts this fallback only for `session_not_found` with the
`SESSION_GONE` disposition. The client checks that a successful response matches the request operation and path group.
Join acceptance must also match the requested session ID.

Each configured lane maintains an authentication-only estimate of its server's Unix time. Before receiving an
authenticated sample, it uses the local wall clock. A signed response supplies the server time and echoes the request
nonce. The client checks the HMAC and nonce before updating its estimate. A success also requires a matching result and
a usable clock mapping. The client advances the sample with local wall-clock elapsed time for later admission
timestamps. This includes time spent suspended. A backward local-clock adjustment temporarily freezes the estimate
rather than moving it backward. A later authenticated response replaces the sample, so an authentication-time mismatch
can be corrected without widening the acceptance window. This estimate never changes the operating-system clock and is
not used for TLS certificate validation, packet deadlines, RTT, logging, or the session clock mapping.

Each server instance also keeps an authentication-only high-water mark for Unix seconds. Timestamp validation and signed
admission responses use that same nondecreasing value. A backward server wall-clock adjustment freezes it until the wall
clock catches up. Clients can refresh their estimate through signed `clock_skew` responses, including further
corrections during a prolonged freeze. The acceptance window is not widened. The creation replay cache serializes
expiration against its latest observed admission time, so an earlier concurrent sample cannot reopen an expired window
after its nonce was removed. A creation request whose window expires while waiting for the cache receives `clock_skew`
with `RETRY_LANE`. Join timestamp validation occurs under the same session lock as generation reservation and samples
the authentication clock there. Creation nonce state and the high-water marks belong to the server instance and are not
persisted across restart.

Creation and join use different replay proofs. Creation retains each authenticated nonce through its inclusive
timestamp-validity window because the request has no existing session generation to consume. Join atomically validates
the timestamp and reserves a strictly greater generation for its stable lane. Accepted generation history remains for
the session's entire lifetime, including after an acceptance write fails or a carrier disconnects. An identical signed
join can therefore reserve its generation at most once, without a separate per-session nonce cache or expiry heap.
Concurrent joins serialize at that reservation. A still-timely replay of a consumed generation returns
`stale_generation`, while a newer generation still requires the correct session HMAC and immutable path group.

Clients generate a fresh random nonce for every creation and join attempt. A nonce also binds a signed response to the
pending request. Generation-based join replay protection retains this response-binding requirement. Clients must not
reuse nonces deliberately. The server checks the timestamp before consuming a join generation.

### Authentication for TCP and TLS lanes

TCP and TLS lanes send the binary client hello defined in [Admission messages](#admission-messages). The HMAC covers all
bytes before the tag, including the mode and the body length. Creation uses the long-term token as the HMAC key. Join
uses the retained session secret.

An unsupported-version rejection can use a zero nonce because the request layout is unknown. Such a response cannot
match a pending attempt. The client rejects the lane without updating its authentication clock.

The long-term token is never sent directly. The returned session secret and all later control frames remain visible and
modifiable on `tcp://`, so HMAC admission does not turn the carrier into a secure channel.

The server accepts timestamps only within a bounded clock-skew window. Creation additionally retains the nonce in its
replay cache for that window. A timestamp outside the window returns retryable `clock_skew` before creation retains the
nonce or join reserves a generation. A creation nonce already retained by the cache returns terminal `replay`. Join
replay protection uses the atomic generation reservation described above. Clock correction never weakens either replay
proof.

### Authentication for WebSocket lanes

WebSocket clients carry the complete binary client hello in exactly one HTTP request header during Upgrade.

```text
Authorization: WireHop-HMAC <base64url-encoded-client-hello>
```

The server matches the scheme name case-insensitively and accepts one or more ASCII spaces before the credential, as
defined in [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html#section-11.4). The client emits one space. Both
creation and join use unpadded base64url with the same strict decoding rules as the rejection header below. The 350-byte
hello limit allows at most 467 encoded characters. The hello's mode selects creation with the long-term token or join
with the retained session secret. Both operations use the same binary parser and field constraints as raw streams.

The HMAC input concatenates the four ASCII bytes `WHOW`, a one-byte method length, method bytes, a two-byte path length,
escaped path bytes, and the canonical binary client hello without its final 32-byte authentication tag. The embedded
hello uses the raw-stream `WHOP` magic, V1 version, body length including the omitted tag, and the corresponding
creation or join mode. All admission fields use exactly the binary hello layout specified below. Fixed-width lengths use
network byte order. The WebSocket prefix prevents a raw-stream authentication tag from being reused on WebSocket, and
vice versa. Binding the mode prevents creation and join tags from being interchangeable even if their keys happen to
match.

This encoding reuses the binary hello's version, field validation, and operation semantics while retaining
authentication before HTTP Upgrade. It adds no round trip or per-Data-frame overhead. HMAC admission does not encrypt
the session secret returned after the upgrade or any later control frames. Production traffic over untrusted networks
requires `wss://`.

WebSocket admission uses HTTP `GET`. Lane URLs and admission requests use an exact path with no query component,
including an empty trailing query marker. The canonical escaped path is limited to 8 KiB so it fits the direct server's
16 KiB request-header budget together with the authorization value and Upgrade headers. Reverse proxies must preserve
both the escaped path and `Authorization`.

The server checks the HTTP/1.1 Upgrade headers, including the WebSocket version, key, origin when present, and complete
subprotocol list, before consuming a creation nonce, reserving a join generation, or allocating a session. A failed
check returns an unsigned HTTP error and leaves detached sessions available for reconnect. The server validates the
WireHop authentication, target, lane, generation, path-group, nonce, and timestamp fields before accepting the WebSocket
upgrade. It applies the same creation nonce cache and atomic join timestamp and generation reservation as raw-stream
admission. A creation nonce remains cached until the complete inclusive timestamp-validity window has elapsed. A
repeated creation nonce returns `replay`, and a consumed join generation returns `stale_generation`.

The direct server uses a 16 KiB request-header budget, and the client limits relay or proxy response headers to 16 KiB
during the WebSocket handshake.

After a successful Upgrade the server sends its signed acceptance in a dedicated binary message. On admission rejection
it instead sends the signed rejection in one `WireHop-Rejection` response header before Upgrade. Its unpadded base64url
encoding occupies at most 767 characters, derived from the 575-byte maximum server hello. Decoding rejects CR, LF,
padding, and nonzero unused trailing bits. An explicit CR/LF check is necessary because Go
[Base64 strict decoding](https://pkg.go.dev/encoding/base64#Encoding.Strict) still ignores those characters.

Authentication and clock-skew rejections use HTTP 401 with `WWW-Authenticate: WireHop-HMAC`. Target denial uses 403,
replay and generation conflicts use 409, an unknown session uses 410, admission rate limiting uses 429, and temporary
server failures use 5xx.

Failures before WireHop parses the admission fields and failures in WebSocket Upgrade validation can produce unsigned
HTTP responses or close the connection. These failures do not carry authenticated WireHop rejection metadata. An
unsupported WireHop version in the client hello, a missing `wirehop.v1` offer, or an invalid subprotocol list returns
HTTP 400. An invalid or disallowed `Origin` returns HTTP 403. An unsupported WebSocket version returns 400 with
`Sec-WebSocket-Version: 13`. The server reserves 426 for a missing or invalid HTTP/1.1 Upgrade and includes
`Connection: Upgrade` and `Upgrade: websocket` in that response, consistent with
[RFC 9110 Section 15.5.22](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.5.22).

The client trusts this metadata only after verifying the HMAC and exact request nonce. A valid `clock_skew` rejection
carries `RETRY_LANE`. It refreshes the lane's authentication clock before the next attempt. Authentication failure and
nonce replay remain terminal. Missing, malformed, incorrectly signed, or request-mismatched metadata cannot alter the
authentication clock.

The client classifies a rejected Upgrade from the HTTP status and response headers without waiting for a response body.
It does not follow HTTP redirects during WebSocket admission. A lane URL is an exact admission endpoint, and forwarding
the signed hello to a redirected URL would weaken that boundary. Unsigned HTTP 408, 429, and 5xx responses are
retryable. Every other unsigned non-upgrade HTTP response permanently rejects only that lane candidate. In particular,
HTTP 410 triggers session replacement only when its rejection metadata authenticates a `SESSION_GONE` result.

An invalid HTTP 101 response, including a missing, repeated, or incorrect subprotocol selection, disables that lane
candidate. After a valid Upgrade, the client allows one handshake timeout for the complete server hello. A local timeout
or transport interruption during this exchange is retryable. The client ignores `WireHop-Rejection` on every HTTP 101
response.

## TLS policy

WireGuard payload encryption does not protect WireHop authorization material, target metadata, lane joins, session
controls, or scheduling feedback. TLS provides confidentiality and integrity for this carrier-level state.

Plaintext carriers require the explicit `--allow-insecure` CLI flag and a trusted network path.

Neither `tcp://` nor `ws://` provides carrier confidentiality or integrity. Both expose the returned session secret and
later control frames after HMAC-authenticated admission. Neither transmits the long-term token in the creation request.

Clients using `tls://` or `wss://` validate the server certificate chain and hostname. A fixed lane resolution changes
only the socket destination, so the URL hostname still supplies the TLS SNI and certificate identity.
`--tls-server-name` remains an explicit global override for deployments whose URL itself must use an IP address. It does
not disable certificate validation. Both sides require TLS 1.2 or later.

The client shares one bounded 64-entry TLS session cache across reconnect generations. Cache keys separate HTTPS proxy
TLS from target TLS, separate raw TLS from WSS, and include the connected socket endpoint when it is observable. Direct
lanes and HTTPS proxy first hops therefore retain independent tickets for different IP addresses behind one hostname. A
tunneled WSS target uses its logical address because the proxy does not expose the upstream socket. The HTTPS proxy
handshake offers only HTTP/1.1 through ALPN. WSS uses an HTTP/1.1 Upgrade and does not require ALPN negotiation. Raw TLS
does not claim an HTTP application protocol.

## Security considerations

WireGuard protects its payload, not the WireHop control plane or exposed relay resources. The security boundary is:

| Threat | Mitigation |
| --- | --- |
| Unauthorized relay or lane access | Long-term token, per-lane authentication, and session-bound join HMAC |
| Replay of admission requests | Fresh nonces, bounded timestamp skew, creation replay cache, and atomic join generations |
| Forged authentication time correction | HMAC-authenticated server time bound to the exact request nonce |
| Stale or forged lifecycle feedback | Admission-bound controls, TLS in production, and identity and generation checks |
| Unauthorized target selection | Canonical logical target allowlist checked before server-side resolution |
| DNS target rebinding or compromise | Explicit operator trust in the allowed hostname and WireGuard authentication at every candidate |
| Flooding an allowed target | Authentication, bounded ingress, and deployment-level rate limits when required |
| Injection through a client or forward UDP listener | Bind to loopback or another trusted local interface |
| Direct target traffic entering its local WireGuard tunnel | Forward socket mark or explicit target and DNS routes |
| Direct target overlapping its local listener | Keep every target candidate outside the listener's bound address and port |
| Token, metadata, or control exposure | TLS in production and explicit opt-in for plaintext carriers |
| Connection and admission exhaustion | Global bounds plus deployment admission rate limits when required |
| Packet-retention exhaustion | Per-queue limits, shared process budgets, deadlines, and one migration per packet |
| Detached-session exhaustion | Reconnect grace and detached sessions counted in the global session limit |
| Reconnect storms | Capped exponential backoff with full jitter |

The WireGuard reserved field is public header metadata. Its value is neither a secret nor an authentication mechanism.
Reserved translation does not replace WireGuard peer authentication or, when a carrier relay is used, the WireHop
admission token.

## Data-path I/O

### Carrier writes

All carrier implementations prioritize bounded latency over maximizing bytes accepted by local socket buffers.

Fast-path behavior:

- Enable `TCP_NODELAY` on every carrier TCP connection
- Request a 16 KiB `TCP_NOTSENT_LOWAT` threshold on Linux carrier sockets where supported, independently from
  application retention and without changing the selected congestion controller or send-buffer autotuning
- Use binary WebSocket messages without text encoding or base64
- Schedule each WireGuard datagram independently
- Allow one socket write or WebSocket message to contain several already-scheduled complete WireHop frames
- Coalesce only frames already available to the writer, with no batching timer
- Bound one data batch to 16 frames and 25 milliseconds of estimated capacity, clamped to 1 to 64 KiB before the final
  admitted frame. Startup uses the 1 KiB target, and a single larger frame remains indivisible
- Keep application queues and unconfirmed retention bounded independently from kernel socket buffers
- Use an abortive TCP close for an abandoned generation so unacknowledged stale bytes are discarded

`tls://` Data coalescing considers record packing only when the soft writer budget reaches its 64 KiB maximum. Smaller
budgets retain ordinary coalescing. When an eligible batch would cross a 16 KiB record boundary, the writer compares its
complete-frame prefix with a bounded preview of the remaining queued batch. It prefers that prefix only when the preview
indicates higher average plaintext occupancy across full-sized records. Larger frames and less efficient prefixes retain
ordinary coalescing. The preview does not simulate flight credit. The frame count and flight credit still bound actual
admission, and individual frames remain indivisible. The preview does not wait for additional Data or extend receiver
reads. TLS may use smaller records during connection startup.

Socket write success only means that the local kernel or TLS stack accepted bytes. It never counts as peer delivery or
as permission to release retained backlog and packet state.

For a batch of two or more Data frames, the writer uses the sum of the payload lengths as a lower bound on the encoded
size. If that sum exceeds the write buffer's capacity, it computes the exact size and allocates once. Otherwise, it
appends frames directly and grows the buffer if the headers require more space. Private buffers retain at most 32 KiB
between writes. Larger batches use temporary storage without displacing the ordinary buffer. Batches of two to sixteen
zero-filled capacity probes bypass this sizing step and share a read-only encoding of up to 64 KiB across connections.
These buffers, size-class overhead, and kernel socket buffers are separate from the retained relay-work budget.

The single carrier writer gives internally generated controls priority in bursts of at most eight frames. It coalesces
only already-queued controls by nonblocking dequeue, without a collection timer, and caps each batch by the burst's
remaining frame budget. Each control batch retains the carrier stall deadline. When WireGuard data is ready after such a
burst, the writer sends one data batch before another control burst. Fairness counts frames rather than carrier writes.
During a bounded timing drain, Data writes pause while ordinary controls remain eligible, so report progress can
complete the drain.

Only a `LANE_PROGRESS` frame allows the writer to append another control to the current batch. Every other control ends
the batch and is sent alone if it comes first. Ordinary control queue order is preserved, while the reserved Pong queue
has priority at the start of a control burst. Builders sample timestamps at the writer, and success callbacks run in
queue order only after the complete carrier write succeeds. Ping exposure is published before writing because feedback
can return on another lane before local completion. A rejected queue admission does not consume a Ping ID. A builder or
carrier failure ends the generation and does not imply per-frame transactional completion.

### Carrier reads

All carriers borrow frame contents up to 32 KiB from a buffered reader. Only the first frame can refill the buffer. It
can span several reads, and a partial tail may move within the buffer during a refill. If the content fits only without
the header, the reader consumes the header before refilling. Larger contents use separate storage for that read. Once a
frame is available, the reader also returns any complete buffered followers within the batch limit. WebSocket borrowing
stays within the current binary message.

After the server hello, each WebSocket binary message can contain up to 131,108 bytes, the size of two maximum encoded
frames. The limit applies to the combined message across all its WebSocket fragments.

The reader owns each returned Data region exclusively until the next carrier read. It decodes each region once,
restoring any omitted transport prefix over consumed metadata. UDP submission consumes the resulting contiguous datagram
synchronously.

TCP and TLS readers borrow complete buffered frames before changing the socket read deadline. Every call first checks
its current context. A read that needs more bytes applies that call's deadline before refilling the buffer, including
clearing a deadline from an earlier admission phase. Returned frame payloads remain valid until the next read call.

After admission, WebSocket receivers decode incrementally without requiring a message's closing fragment before
returning a complete prefix. The carrier library fills each requested payload read within its current WebSocket frame. A
32 KiB reader refill can therefore wait for the remaining bytes of that frame, up to the requested length, before
exposing a complete WireHop prefix. A later malformed frame cannot undo a valid prefix already delivered. An incomplete
frame at a normal WebSocket message boundary is a protocol violation. A transport disconnection before that boundary is
a recoverable carrier failure. TLS also must receive and authenticate a complete record before exposing its contents.
Coalescing can therefore change receive latency even without a collection timer. The frame budget and timing boundaries
bound the amount of coalesced work. Liveness checks still govern a blocked carrier. Read-ahead provides no per-packet
latency guarantee.

Transport EOF remains distinct from WebSocket message EOF across HTTP upgrade buffering, TLS, and proxy routes. A failed
WebSocket payload read exposes no partial bytes because client masking may not have been removed yet. Complete WireHop
prefixes returned by successful payload reads remain deliverable before a later transport failure.

WebSocket cancellation applies to the current read, including when another call opened the message. The server reads
`CLOCK_SYNC` under its own handshake deadline.

### UDP batching and buffer ownership

Each Linux UDP reader uses one poll-integrated `recvmmsg` operation to receive the first datagram and up to 15
additional already-ready datagrams. Writers submit ready datagrams with `sendmmsg` and combine compatible
same-destination runs with `UDP_SEGMENT` when supported. Other platforms and sockets without batch access use scalar UDP
I/O. Neither path waits for a batch to fill.

The kernel reads the `UDP_SEGMENT` size as a native-endian 16-bit value. A user-mode emulator that copies this control
value unchanged between architectures with different byte orders can report success while delivering the wrong datagram
boundaries. Run the matching Linux binary on each host.

A GSO size rejection retries only the unsent datagrams without segmentation, preserving ordinary UDP fragmentation
behavior. It does not disable GSO for later batches. An offload capability failure disables GSO on that socket and
retries its unsent datagrams with `sendmmsg`. Per-datagram failures after fallback follow the normal UDP error policy.
Interrupted batch syscalls retry only their unfinished operation. A successful prefix is preserved, so interruption
neither closes the endpoint nor resends datagrams that were already accepted. Each retry re-enters the socket poller to
retain deadline and close handling.

Linux 7.0 before 7.0.11 and Linux 7.1 release candidates before rc5 receive an equal-tail GSO workaround. Batches
smaller than eight datagrams use `sendmmsg` without GSO. Larger batches append a one-byte invalid WireGuard datagram to
an otherwise equal-sized GSO run, avoiding the kernel's final-segment length defect. This extra datagram is not relay
data and does not enter WireHop packet or delivery counters.

The target socket reader uses one timestamp and acquires the routing lock once per batch. It prunes expired routes,
checks each source, and records WireGuard index routes in receive order. The reader releases the lock before acquiring
packet buffers and copying accepted payloads. Linux readers preserve an IPv6 scope ID as a numeric zone so a reply can
reuse the interface index without enumerating local interfaces.

Accepted UDP payloads are copied into reference-counted buffers. Queue admission, control duplication, carrier writes,
and migration transfer or retain explicit ownership. A buffer returns to its pool only after the final owner releases
it. Ordinary size classes cover payloads up to 32 KiB. For larger datagrams, a separate process-wide cache retains up to
16 idle buffers, or at most 1 MiB of payload storage. Acquisition and release never wait for cache space. A larger
allocation can serve a shorter datagram, but only the received bytes enter the packet.

Linux receive staging uses a process-wide pool of up to 16 reusable 16-datagram vectors. The slot limit is independent
of `GOMAXPROCS`, allowing multiple readers to retain staging while copying accepted packets or completing a syscall.
Vectors are allocated only when borrowed and remain cached for reuse. At the maximum, payload storage occupies 16 MiB
plus vector metadata. A reader that cannot borrow a vector continues with one pooled scalar buffer. Both vector and
scalar staging are released before the socket poller waits, so idle Linux readers retain neither a vector nor a payload
buffer. Successful receive staging remains owned until accepted datagrams are copied.

Adjacent transport packets with the same receiver index share the selected target and socket within one UDP write
vector. A new vector starts with a fresh lookup. Control packets and changes of receiver index use their own route
selection. A handshake initiation or a transport packet that first confirms a route starts a new vector. Looking ahead
past a failed write therefore cannot start a handshake timer or switch the active target for an unsent packet.

One session-wide UDP write slot serializes delivery across carrier readers and exclusively owns the deduplication window
and delivery scratch storage. Successful UDP submissions update that window before the slot is released. Failed or
dropped submissions do not record their packet IDs. A separate mutex protects clock-mapping snapshots and updates, and
it is never held during UDP I/O. Acquiring the write slot refreshes the mapping before deadline checks, so waiting for
another lane does not preserve an obsolete mapping. A batch with no deliverable packets starts no UDP write deadline.

### WebSocket transport

Each WebSocket lane uses a separate HTTP/1.1 Upgrade and TCP connection. WireHop does not multiplex lanes over one
HTTP/2 connection. A reverse proxy may terminate the client-side connection and create a new upstream connection, but
WireHop measures the complete carrier instance as one lane. The server marks every admission response
`Cache-Control: no-store`.

The reverse proxy must preserve the exact request path and `Authorization` header, forward the HTTP/1.1 Upgrade and
selected subprotocol, pass the `WWW-Authenticate` and `WireHop-Rejection` response headers, permit a long-lived
full-duplex upgraded stream, and use timeouts compatible with the intended lane lifetime. It must not cache, intercept,
or replace WireHop admission responses. Redirects and path rewriting are incompatible with authenticated lane joins. TLS
termination at the proxy is allowed. The WireHop listener scheme must match the proxy-to-server connection, so a
plaintext `ws://` upstream still requires `--allow-insecure` even when the client-facing URL is `wss://`.

The client offers and the server requires the exact `wirehop.v1` WebSocket subprotocol. All `Sec-WebSocket-Protocol`
request fields form one comma-separated list of unique, case-sensitive HTTP tokens, as specified in
[RFC 6455 Section 4.1](https://www.rfc-editor.org/rfc/rfc6455.html#section-4.1). The server ignores empty list elements
under [RFC 9110 Section 5.6.1.2](https://www.rfc-editor.org/rfc/rfc9110.html#section-5.6.1.2) and validates every offer,
including those after the match. The response must contain exactly one such field with the single value `wirehop.v1`,
consistent with
[RFC 6455 Section 11.3.4](https://www.rfc-editor.org/rfc/rfc6455.html#section-11.3.4).

WireHop permits an absent `Origin`. If present, a single field must contain one
[serialized origin](https://www.rfc-editor.org/rfc/rfc6454.html#section-7.1) of the form `scheme://host[:port]`. The
host and explicit port must match the request's `Host` field, ignoring ASCII case. IPv6 literals require brackets. A
proxy can terminate TLS, so the scheme need not match the upstream connection. User information, paths, queries, and
fragments are invalid.

WebSocket compression is disabled because encrypted WireGuard payloads are effectively incompressible.

WebSocket control frames are handled by the carrier library. Direct write deadlines are cleared after each operation so
an idle lane can still answer WebSocket Ping frames.

WebSocket lanes honor `HTTP_PROXY`, `HTTPS_PROXY`, and `NO_PROXY`. Proxy selection maps `ws://` to HTTP policy and
`wss://` to HTTPS policy. Secure WebSocket lanes use CONNECT through selected HTTP or HTTPS proxies. Selected `socks5`
and `socks5h` proxies use their native TCP tunneling behavior. SOCKS user info requires a 1-255 byte username and a
password of at most 255 bytes. Proxy IP literals must identify a unicast destination. IPv6 literals require brackets,
and link-local IPv6 addresses require a zone identifier. The client validates the selected proxy before binding the
local UDP socket.

Rejected HTTP proxy tunnels preserve their numeric CONNECT status. Authentication or policy rejection, including HTTP
407 and 403, disables that lane. HTTP 408, 429, and 5xx remain retryable. These decisions use the same status policy as
WebSocket upgrade failures and never depend on a proxy's reason phrase, response headers, or body.

Raw `tcp://` and `tls://` lanes dial their declared or fixed-resolution destinations directly and do not consult these
proxy variables.

A fixed-resolution WebSocket lane requires direct access because a forward proxy could resolve the logical hostname
independently. A lane URL with an IPv6 zone also requires direct access because the zone identifies an interface on the
client. Client validation rejects any forward proxy selected for either kind of lane before binding the local UDP
socket. Operators can select direct access with [`NO_PROXY`](../README.md#websocket-proxies). A proxy's own IPv6 address
may include a zone because the client opens that first-hop socket locally.

### Carrier teardown

On orderly shutdown of an admitted WebSocket lane, each endpoint attempts a WebSocket Close with
[status 1000](https://www.rfc-editor.org/rfc/rfc6455.html#section-7.4.1) and an empty reason. A separate 200-millisecond
budget covers waiting for any current write, sending Close, receiving the peer's Close, and releasing the transport. On
expiry WireHop closes the socket beneath WebSocket and TLS. This exchange requires no WireHop acknowledgment. Failed
admissions skip it. TCP and TLS stream lanes retain their normal close behavior.

An abandoned generation, a detected system resume, a Ping inactivity timeout, or a carrier write timeout triggers
abortive teardown. WireHop closes the underlying TCP socket before releasing TLS or WebSocket state. Configuring zero
linger alone is insufficient because TLS closure can attempt to send a close notification while the send buffer is full.
Once WebSocket teardown starts, an application writer cannot clear the deadline of a concurrent TLS close.

## Frame protocol

WireHop V1 frames delimit packets and control messages within a byte stream or WebSocket message. The client and server
must agree on admission and frame layouts, directions, and state transitions. V1 does not negotiate individual
revisions. Earlier builds use the same version and WebSocket subprotocol with incompatible rules. Upgrade both ends
together.

### Encoding conventions

`uvarint` is shortest-form unsigned LEB128. Each byte contributes seven value bits, least-significant group first, and
its high bit indicates another byte. Zero occupies one byte. A `uint64` occupies at most ten bytes, and the tenth byte
can contain only bit 0. Nonminimal encodings, overflow, and values outside a field's semantic bounds are protocol
violations. An integer cannot span admission bodies, WireHop frames, or WebSocket messages. A stream that ends partway
through a header or payload fails with unexpected EOF. These rules apply to every `uvarint` field in an admission body
or frame payload. Integer fields retain their full unsigned 64-bit range where their semantics permit it. Admission
hellos use the mixed fixed-width and variable-width layouts in the next subsection.

Control messages encode each Boolean as a canonical `uvarint` containing `0` or `1`. The common frame header and the
Data layout byte define their own flag bits.

Protocol timing samples and runtime packet deadlines use unsigned integer microseconds. Encoded Data deadlines use
unsigned integer milliseconds rounded up from runtime deadlines. Authentication timestamps remain Unix seconds.

Within a message, the common prefix and variant selector precede the fields they govern. Identifiers generally precede
status, counters, and timestamps. Timestamps follow event order. Limits and variable-length content follow the values
they qualify. An authentication tag always comes last. Packed fields and shared layouts take precedence over this
convention. The tables below specify the exact wire order.

### Admission messages

Every admitted generation exchanges one client hello and one server hello before in-session framing begins. Creation and
join use the same layouts on all carriers. Success returns the accepted path group and clock-bootstrap timestamps.
Creation also returns the new session credentials. The client must receive and authenticate a successful server hello
before sending any in-session frame.

Both hellos share a 29-byte prefix, followed by a suffix of `N` bytes and a 32-byte HMAC-SHA256 tag. Each complete hello
occupies `61 + N` bytes. Fixed-width integers in hellos use network byte order. `U(x)` is the byte length of the
canonical `uvarint` encoding of `x`.

| Offset | Size | Client hello | Server hello |
| ---: | ---: | --- | --- |
| 0 | 4 | Magic `WHOP` | Magic `WHOR` |
| 4 | 2 | Protocol version `1` | Protocol version `1` |
| 6 | 2 | Body length | Body length |
| 8 | 1 | [Mode](#client-hello-suffix) | [Result](#server-hello-suffix) |
| 9 | 8 | Client Unix seconds | Server Unix seconds |
| 17 | 12 | Request nonce | Echoed request nonce |
| 29 | N | Mode-specific suffix | Result-specific suffix |
| 29 + N | 32 | Authentication tag | Authentication tag |

Each success has the same value as its request mode. Both modes share `REJECTED`. Unknown modes and results are invalid.

The body length includes the tag and excludes the eight-byte preface. The HMAC covers every byte before the tag,
including the preface. Only WebSocket client hellos prepend the
[method and path binding](#authentication-for-websocket-lanes) to the HMAC input. Raw readers check the preface and body
length before reading or allocating the body. WebSocket readers bound encoded headers before decoding and limit the
first server message to the maximum server hello size.

Both Unix timestamps must be positive signed 64-bit values. The server must echo the client's nonzero nonce. A raw
stream rejection for an unsupported version may use a zero nonce because the request layout is unknown.

#### Client hello suffix

Both modes start with the lane ID, generation, and path group ID as three nonzero `uvarint` values. Let `V` be their
combined length.

| Value | Mode | Remaining fields | Complete hello size |
| ---: | --- | --- | --- |
| 1 | `CREATE` | Canonical ASCII `HOST:PORT` target, at most 259 bytes | `61 + V + target length` |
| 2 | `JOIN` | Nonzero session ID (16 bytes) | `77 + V` |

The maximum client hello size is 350 bytes. A join with three single-byte integers occupies 80 bytes.

#### Server hello suffix

Both successes start with the server receive time `t2` and send time `t3` (two `u64` values in monotonic microseconds),
then the nonzero session ID (16 bytes) and nonzero path group ID (`uvarint`). The receive time cannot exceed the send
time. Only creation appends the nonzero session secret. A rejection contains only [ErrorInfo](#error) in its suffix.

| Value | Result | Suffix | Complete hello size |
| ---: | --- | --- | --- |
| 1 | `SESSION_CREATED` | Success fields, session secret (32 bytes) | `125 + U(group)` |
| 2 | `LANE_ACCEPTED` | Success fields | `93 + U(group)` |
| 3 | `REJECTED` | `ErrorInfo` | `63 + diagnostic length` |

A single-byte path group ID gives 126 bytes for creation and 94 for join acceptance. A rejection with a 512-byte
diagnostic sets the maximum server hello size of 575 bytes. Rejections use only the authenticated Unix time for
admission-clock recovery.

### Carrier mapping

TCP and TLS carry the binary hellos directly on the ordered stream, followed by length-prefixed frames on success.

WebSocket clients send the client hello in the Upgrade request as specified in
[Authentication for WebSocket lanes](#authentication-for-websocket-lanes). HTTP 101 completes the Upgrade. The first
server message must be binary and contain exactly one complete successful server hello without a WireHop frame header.
It can span WebSocket fragments. The client reads the entire message before accepting it. A rejection after Upgrade, a
partial hello, trailing bytes, or a repeated hello violates the protocol.

Each subsequent server message and every client message carries one or more complete WireHop frames. A frame cannot span
messages. Text messages, empty messages, and trailing partial frames are protocol violations.

### Frame format

Every in-session frame has a common header followed by a type-specific payload.

| Order | Encoding | Field |
| ---: | --- | --- |
| 1 | Little-endian `u16` | Type in bits 0 through 3, low 11 length bits in bits 4 through 14, `E` (Length extension present) in bit 15 |
| 2 | Optional `u8` | High length bits when `E` is `1` |
| 3 | N bytes | Type-specific payload |

`E` is a one-bit presence flag. A value of `0` omits the high length byte, and `1` requires that byte. It does not
negotiate a protocol extension or change the frame type.

Type zero is invalid. Types 10 through 15 are reserved and must be rejected. The content length excludes the common
header and cannot exceed 65,551 bytes. The common header occupies two bytes through content length 2047 and three bytes
thereafter. When present, the extension byte must be nonzero, and the content length is
`(base >> 4 & 0x7ff) | (extension << 11)`. An absent extension has value zero. For example, Data content lengths 32,
1452, 2048, and 65,551 have headers `02 02`, `c2 5a`, `02 80 01`, and `f2 80 20`. The maximum encoded frame is 65,554
bytes. Readers check the frame type and its payload size limit from the header before waiting for or allocating the
payload. Each payload parser then validates the required fields and their values.

### Frame types

V1 groups frames by clock initialization, data and progress, timing, and termination. The registry and payload
descriptions use the same order.

Frame names use nouns or noun phrases for information, state, and processes. In `CLOCK_SYNC`, `SYNC` stands for
synchronization. Commands use a verb followed by its object, as in `CLOSE_SESSION`. `PING` and `PONG` keep their
conventional names.

| ID | Frame | Payload size | Allowed use |
| ---: | --- | ---: | --- |
| 1 | `CLOCK_SYNC` | 2 to 20 bytes | Client to server, first post-admission frame |
| 2 | `DATA` | 32 to 65,551 bytes | Both directions after admission |
| 3 | `LANE_PROGRESS` | 5 to 50 bytes | Both directions after admission |
| 4 | `PING` | 1 to 10 bytes | Both directions after admission |
| 5 | `PONG` | 3 to 30 bytes | Both directions after admission |
| 6 | `RTT_CALIBRATION` | 1 to 35 bytes | Direction and phase depend on the calibration operation |
| 7 | `ABANDON_LANE` | 2 to 20 bytes | Both directions after admission |
| 8 | `CLOSE_SESSION` | 0 bytes | Client to server after admission |
| 9 | `ERROR` | 2 to 514 bytes | Both directions after admission |

These are encoded payload bounds. Monotonic timestamps occupy up to ten bytes on the wire, but the
[clock estimator](#clock-mapping) accepts values only through `2^63 - 1` microseconds. With timestamps in that range,
the largest `CLOCK_SYNC`, `PONG`, and calibration Reply payloads are 18, 28, and 33 bytes respectively.

### Ordering and termination

The numeric order of frame IDs and RTT calibration kinds does not determine send order, valid state transitions, or
scheduling priority. Each generation has two independently ordered directions. There is no total order across lanes.

1. A rejected hello ends admission. A successful hello permits the server to send frames immediately.
2. The client sends exactly one `CLOCK_SYNC` as its first frame after authenticating success. The server validates the
   clock sample before processing any later client frame on that generation.
3. Data and control frames may then interleave subject to their direction and phase rules. A frame in the wrong
   direction or phase is a protocol violation.
4. `ABANDON_LANE` targets an explicit generation. It leaves an unrelated carrying lane and the session open.
5. `CLOSE_SESSION` and `ERROR` are final on the sending generation. Earlier frames may share the same write. After
   writing the terminal frame the sender stops without waiting for a WireHop acknowledgment. The receiver stops
   processing that generation. `CLOSE_SESSION` and session-ending dispositions also close the other lanes. Frames
   already in flight in the opposite direction or on another lane can cross termination.

### Identifier namespaces

Identifiers are nonzero. A replacement session has fresh namespaces even when the client reuses its configured lane and
path group numbers.

| Identifier | Namespace | Assignment |
| --- | --- | --- |
| Request nonce | Admission attempt | Client generates 12 fresh random bytes for every attempt, including retries |
| Session ID | Server | Server generates 16 random bytes at creation and retains the ID across joins |
| Path group ID | Session | Client assigns one stable number per configured group |
| Lane ID | Session | Client assigns one stable number per configured lane and binds it to a path group |

The following unsigned 64-bit counters start at 1 and never wrap. A receiver can observe gaps except in Ping IDs.

| Counter | Namespace | Advancement | On exhaustion |
| --- | --- | --- | --- |
| Generation | Lane in a session | Client increments per reconnect attempt | Replace session |
| Packet ID | Session direction | Sender increments per new packet | Replace session |
| Ping ID | Lane generation and direction | Sender increments per Ping | Reconnect lane |
| Calibration operation ID | Session | Client increments per operation, shared across targets | Stop calibration |

The server requires a strictly newer generation on each join. Packet copies retain their ID and can arrive out of order.
Capacity probes consume no packet ID. A Pong echoes the Ping ID. The Data count and latest Ping ID in `LANE_PROGRESS`
are cumulative observations, initially zero. Reports can skip intermediate values.

### Frame definitions

The following payload layouts omit the shared frame header. Integers use `uvarint` unless a different encoding is
specified. Named Boolean fields accept only `0` and `1`. Fixed field sequences end after their final field, while Data
and Error consume their remaining content as specified below.

#### Clock sync

The payload contains the client's request send time and response receive time in monotonic microseconds, in that order.
The receive time must be at least the send time.

The server combines these fields with the receive and send times from its admission response on the same generation.
Clock mapping and its uncertainty determine whether the sample is usable.

#### Data

Each ordinary Data frame carries one WireGuard datagram. Its first content byte specifies both integer widths and
whether the fixed transport prefix is implicit.

| Order | Encoding | Field |
| ---: | --- | --- |
| 1 | `u8` | Packet ID width `I` in bits 0 through 3, deadline width `D` in bits 4 through 6, implicit prefix in bit 7 |
| 2 | `I` bytes, little-endian | Direction-local packet ID |
| 3 | `D` bytes, little-endian | Absolute deadline in sender monotonic milliseconds, rounded up |
| 4 | Remaining bytes | WireGuard datagram with the indicated prefix omitted |

Both integers are nonzero and unsigned. The packet ID uses the shortest width from 1 through 8 bytes. The deadline uses
the shortest width from 2 through 7 bytes and must fit in unsigned 64-bit microseconds after conversion. The two-byte
minimum leaves at least four bytes of metadata available for in-place prefix restoration. Only a two-byte deadline below
256 milliseconds has a zero high byte. Any other redundant high byte is invalid.

Bit 7 is set exactly when the datagram starts with `04 00 00 00`, the standard
[WireGuard transport prefix](https://www.wireguard.com/protocol/). The sender omits those four bytes and the receiver
restores them. With bit 7 clear, the complete datagram follows the deadline. Explicitly carrying the standard prefix in
this form is invalid. The reconstructed datagram must pass WireGuard classification. The session comes from the lane
handshake, and duplicate and migrated copies keep the same packet ID and deadline.

For a datagram of length `P`, let `K` be 4 for an implicit prefix and 0 otherwise. The content length is
`L = 1 + I + D + P - K`. The complete frame adds a two-byte common header for `L < 2048` or a three-byte header
otherwise. Overhead ranges from 2 to 15 bytes with an implicit prefix and from 6 to 19 bytes with a complete datagram.
For example, layout byte `c4` selects a four-byte packet ID, a four-byte deadline, and an implicit prefix. A 1452-byte
datagram then occupies 1459 bytes.

The `CAPACITY_PROBE` variant of Data has a 4093-byte payload consisting of layout byte `00` and exactly 4092 opaque
padding bytes. No other Data content starting with zero is valid. A probe represents a zero ID and deadline. The
three-byte frame header brings the total to 4096 bytes, so four probes fit one full-sized TLS record and eight fit the
carrier read buffer. Each probe counts toward cumulative Data feedback and encoded-byte thresholds. Padding never enters
UDP, deduplication or migration.

The WireHop protocol accepts at most 65,535 bytes of UDP payload for one datagram. UDP ingress reserves one additional
receive-buffer byte and drops any larger datagram, so an unsupported IPv6 UDP jumbogram cannot be truncated into an
apparently valid frame.

#### Lane progress

The payload contains the lane ID, generation, cumulative parsed Data-frame count, latest parsed Ping ID, and report
delay in microseconds, in that order.

The lane ID and generation must be nonzero. The Data-frame count includes capacity probes. It counts each parsed frame
regardless of later deduplication or UDP delivery. The Data-frame count and latest parsed Ping ID start at zero for each
generation. The report identifies the generation being acknowledged independently of the lane carrying it.

#### Ping

The payload contains only the Ping ID.

Each direction permits one outstanding Ping per generation. The sender retains its send time locally. The receiver
rejects a first ID other than 1 and any subsequent gap, repetition, or decrease.

#### Pong

The payload contains the Ping ID, receive time, and send time, in that order. Both times are in microseconds.

The ID must match the sole outstanding Ping on the carrying lane after its writer has recorded the local send time.
Receive time cannot exceed send time. Ping and Pong have no Data-pause semantics.

#### RTT calibration

Every RTT calibration frame starts with a kind that determines the remaining fields. The sender omits unused fields.

Kind values follow the normal flow from the optional `HINT` through preparation (`BEGIN` to `READY`) and measurement
(`PROBE` to `RESULT`). `CANCEL` is listed last because it exits preparation early.

| Value | Kind | Direction | Remaining payload, in wire order |
| ---: | --- | --- | --- |
| 1 | `HINT` | Server to client | None |
| 2 | `BEGIN` | Client to server | Operation ID |
| 3 | `INCLUDE_LANE` | Server to client | Operation ID |
| 4 | `READY` | Server to client | Operation ID, `accepted` |
| 5 | `PROBE` | Client to server | Operation ID, probe send time `t1`, remaining hold in microseconds |
| 6 | `REPLY` | Server to client | Operation ID, probe receive time `t2`, reply send time `t3`, remaining hold in microseconds |
| 7 | `RESULT` | Client to server | Operation ID, `valid`, reply receive time `t4` |
| 8 | `CANCEL` | Both directions | Operation ID |

Hint suggests a new calibration of the carrying generation. It has no operation ID, promises no pause, and requires no
response. The client ignores it during an operation or cooldown. Begin starts preparation. `INCLUDE_LANE` asks the
client to enroll the carrying generation by sending Begin with the same ID. It is ignored unless that operation is still
accepting targets and the generation is new to it. It can never start an operation.

Concurrent targets share the client-assigned operation ID and session pause. Each target exchanges Begin, Ready, Probe,
Reply, and Result on its actual carrier generation. Either endpoint can send Cancel on any current lane to withdraw
preparation for the entire operation. Cancel requires no response.

In Ready, `accepted = 1` confirms completed server preparation and prefix proof. A value of `0` declines only that
target without acquiring a pause for the request.

In Result, `valid = 1` means the client applied the sample and its prefix proof still held when the writer built Result.
The server must validate the sample independently before applying it. With `valid = 0`, the server must discard the
sample and the client must still encode `t4` as zero. This can happen if the client loses proof after applying the
sample locally. It does not undo that update. A valid sample can also have `t4 = 0`.

Calibration holds cannot exceed 4,000,000 microseconds. Probe requires a positive hold, and a zero Reply hold rejects
the calibration. Receive time `t2` cannot exceed reply send time `t3`. The maximum content is a 35-byte Reply with a
full-width operation ID and timestamps and a four-byte hold.

Frames from retired connection generations are ignored. On a current generation, direction is checked before operation
identity, so a wrong-direction message is a protocol violation even when its operation ID is stale. Begin can start a
new operation or enroll a target during an active operation's preparation. A repeated Begin for a target that has
already begun is ignored. Outside the active operation the server ignores IDs below the highest Begin or Cancel ID it
has received from the client. If it declined that highest ID, it also declines the first Begin for that ID on each
additional lane until a client Cancel retires the ID. This decision holds even if the cooldown ends between arrivals.
Other repeated IDs are ignored.

The client can send Cancel only before building its first Probe. A client Cancel retires its ID at the server even if it
overtakes every Begin. It releases matching preparation until the server receives its first Probe, including while a
positive Ready write is blocked.

The server can send Cancel only before building its first positive Ready. The client honors it only for the active ID
and only until it builds its first Probe. A server Cancel cannot reserve or retire a future client ID. Neither endpoint
echoes Cancel. Crossed, repeated, or late cancellations cannot retract a timed hold, affect another operation, or
restart the cooldown.

For Ready, Probe, Reply, and Result, an operation ID that does not match the active operation is ignored, whether it is
lower or higher. Messages for unenrolled or completed targets are also ignored after direction validation. For a live
enrolled target of the matching operation, these phases must match its expected phase, otherwise they are protocol
violations. Every payload must end at its kind's final field.

#### Abandon lane

The payload contains the lane ID followed by the generation. Both must be nonzero. Either endpoint can request
abandonment of that exact generation over any active lane.

#### Close session

Only the client can send `CLOSE_SESSION`. It has an empty payload. The complete frame is `08 00` in hexadecimal. Any
nonzero payload length is invalid. The carrying lane identifies the session.

#### Error

An admission rejection suffix and an in-session `ERROR` payload use the same `ErrorInfo` layout. The admission attempt
or carrying generation identifies the affected lane and session. The sender cannot name a different generation.

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 1 | Code (`u8`) |
| 1 | 1 | Disposition (`u8`) |
| 2 | 0 to 512 | Remaining bytes, each in the printable ASCII range `0x20` through `0x7e` |

The code identifies the cause independently of the recovery decision. Numeric values carry no severity or retry order.

The implementation declares error codes in numeric order. This table groups them by category. Each new code takes the
next value above the highest assigned number. Existing codes keep their values.

| Category | Value | Error code | Meaning |
| --- | ---: | --- | --- |
| Format | 1 | `malformed` | Invalid message encoding |
| Format | 2 | `unsupported_version` | Incompatible WireHop version |
| Authentication | 3 | `authentication` | Invalid authentication material |
| Authentication | 4 | `replay` | Reused creation nonce |
| Authentication | 14 | `clock_skew` | Authenticated timestamp outside the acceptance window |
| Policy | 5 | `target_denied` | Target outside the allowlist |
| Session state | 6 | `session_not_found` | Unknown or expired session |
| Session state | 7 | `stale_generation` | Join generation did not increase |
| Capacity | 8 | `lane_limit` | Per-session lane limit |
| Capacity | 9 | `session_limit` | Server session limit |
| Capacity | 12 | `rate_limited` | Temporary admission or reconnect throttling |
| Protocol | 10 | `protocol_violation` | Admission or in-session rule violation, including a changed path group |
| Service | 11 | `unavailable` | Temporary server or target failure |
| Service | 13 | `internal` | Unexpected server failure |

The disposition identifies the affected resource and the recovery action. Lane dispositions precede session
dispositions. Each group starts with retry and ends with rejection. The
[client's admission state](#error-classification) determines whether a candidate can affect an existing session.

| Value | Disposition | Effect |
| ---: | --- | --- |
| 1 | `RETRY_LANE` | Retry the lane after backoff |
| 2 | `REJECT_LANE` | Stop using that lane for the session |
| 3 | `RETRY_SESSION` | Retry creation or replace the session after backoff |
| 4 | `SESSION_GONE` | The session is absent. Retry creation or invalidate the retained session |
| 5 | `REJECT_SESSION` | Reject the creation candidate or terminate the established session |

Unknown codes and dispositions are invalid. `clock_skew` is valid only in an admission rejection with `RETRY_LANE`.
Diagnostic text has no effect on recovery.

On an in-session protocol violation the receiver attempts to queue `ERROR` with `protocol_violation` and `REJECT_LANE`
through the normal single writer. If the bounded control queue accepts it, the lane waits at most 200 milliseconds for
write completion before closing. Transport and local UDP failures follow their own lifecycle paths.

### Delivery feedback and packet identity

Each direction reports the lane identifier, connection generation, cumulative number of parsed Data frames, latest
parsed Ping ID, and report-construction delay. Counts start at zero for each generation and never wrap. A parsed Ping
requests immediate feedback, including over an alternate lane, so the same small timing request tests both carrier
liveness and the cross-lane feedback path. Capacity padding uses the same Data counter and retained FIFO. Ping traffic
does not estimate capacity.

Feedback is due immediately after idle or when unreported progress reaches 256 Data frames or 256 KiB of encoded Data.
For smaller bursts the interval is the shorter of 25 milliseconds and one quarter of the latest usable RTT, with a
1-millisecond minimum. The client seeds this interval from the admission exchange. The server completes the same
exchange on receipt of `CLOCK_SYNC`. Without a usable sample, the interval is 25 milliseconds. The timer starts at the
first parse beyond the most recent report snapshot, including progress during its write. While a snapshot is pending,
further reports wait for a copy to complete or for four report intervals to elapse. The next report includes all
progress to date. The timer stops when all progress is reported.

The delay field measures time from the newest parse in that snapshot to its construction by the carrying lane's writer.
It includes report timer and control queue delay, but excludes the following carrier write and network propagation.

A consecutive received Data batch, including any capacity probes, is fully validated before its packet and encoded-byte
totals enter the progress accumulator under one lock. Feedback can observe the previous prefix or the complete validated
batch. Invalid Data or counter overflow rejects the complete batch without changing progress or submitting packets to
UDP. This adds no batch collection wait.

A report may travel over any connected, non-abandoning lane in the session, including a degraded lane. Outbound deadline
risk must not suppress reverse-direction parsing feedback or prevent two degraded peers from recovering. Reports
acknowledge carrier parsing and do not promise UDP submission or WireGuard authentication. The sender reconstructs
acknowledged bytes from its exact retained FIFO prefix, so a redundant cumulative byte field is unnecessary. A future
Data count or a Ping ID not yet exposed to the target generation's writer is a protocol violation. Data and Ping
progress must advance monotonically together. A mixed regression and advance is invalid, while a duplicate or wholly
stale snapshot is ignored without changing capacity, timing, or ownership.

Applying an accepted report releases the cumulative prefix and publishes its derived delivery estimate, routed feedback
delay, and normal and probe send windows under the same store mutex. A queued writer cannot refill the preceding window
between acknowledgment and the estimate update. Already committed bytes can exceed a newly reduced window and must drain
before further frames fit. Invalid, duplicate, or stale reports do not change the windows.

A changed report snapshot is offered to its target lane and the best alternate lane when connected and not abandoning.
Each writer constructs its own delay value for that same cumulative snapshot. The first completed carrier write marks
the snapshot reported, and duplicate callbacks are coalesced. If no copy completes, the snapshot becomes eligible again
after four report intervals. Only valid matching-generation progress or complete generation drain releases the sent
FIFO. Reports from an obsolete generation are ignored.

New packet IDs start at 1 and increase strictly within each session direction. The scheduler sizes the next candidate ID
before selecting eligible lanes and commits it only after at least one copy enters a lane transmission store. Every
proactive duplicate or migrated copy preserves that ID. Exhausting the 64-bit identifier space requires session
replacement rather than zero-value reuse.

### Clock mapping and liveness

#### Clock mapping

The creation exchange bootstraps the session clock mapping with four monotonic timestamps:

```text
t1 = client request send
t2 = server request receive
t3 = server response send
t4 = client response receive

server_minus_client_offset = ((t2 - t1) + (t3 - t4)) / 2
offset_span = abs((t4 - t1) - (t3 - t2))
initial_uncertainty = ceil(offset_span / 2)
```

The client derives the initial mapping and sends `t1` and `t4` in the first clock-sync frame. The server retains its own
`t2` and `t3` for that carrier generation, so concurrent joins cannot mix timing samples. Carrier ordering ensures that
the server completes the sample before parsing any following Data. Fresh data can follow in the next carrier write or
WebSocket message without an acknowledgement or extra round trip.

Ping and pong frames refresh the session clock mapping and provide lane-local RTT observations. A sample is usable only
when its uncertainty is at most five seconds. Every usable join or ping sample replaces the current session mapping.
Keeping an older, more precise sample indefinitely would ignore subsequent clock drift. A matching Pong with excessive
uncertainty still proves receive liveness but updates neither the mapping nor RTT. Excessive initial uncertainty fails
admission as a recoverable timing failure. Mappings are not averaged across lanes. Path delay and delivery-rate
estimates remain lane-local. A joining lane's usable admission sample refreshes the shared mapping immediately, while
lane-specific RTT and delivery-rate observations continue in the background. For WebSocket admission, the client send
timestamp is sampled when HTTP headers are written, after proxy and TLS preparation. Preparation delay does not enter
that clock sample.

A matching Pong still confirms liveness when its peer processing span exceeds locally measured elapsed time. A usable
clock mapping can still update, but that sample does not change RTT or feedback cadence. Clock-rate differences during a
long processing wait can produce this negative adjusted RTT. Treating it as a one-microsecond RTT would corrupt the
delivery window's minimum. An exactly zero adjusted RTT retains a one-microsecond floor because timestamp quantization
can produce zero for a genuinely short exchange.

Every accepted join produces the same four-timestamp sample, and the client sends exactly one clock-sync frame first on
the new generation. An additional lane updates the mapping without blocking traffic on existing active lanes. The server
never sends a clock-sync frame to the client. Later bidirectional clock updates use ping and pong. The receiver maps the
sender's absolute deadline into its local protocol clock and drops an expired frame before writing its payload to UDP.

The estimator requires ordered local and remote spans and four timestamps in the inclusive range `0` through `2^63 - 1`
microseconds for signed offset arithmetic. A larger timestamp is encodable as a `uvarint`. In an accepted server hello,
`CLOCK_SYNC`, or `PONG`, it is a protocol violation. In a structurally valid calibration exchange it invalidates that
target's timing evidence. The estimator limit does not apply to Data deadlines. Deadline checks use the latest edge of
the mapped uncertainty interval, so asymmetric delay does not make the receiver drop a packet earlier than the sample
supports.

Linux protocol clocks use `CLOCK_BOOTTIME`, and Darwin protocol clocks use `CLOCK_MONOTONIC_RAW`, so packet deadlines
and clock samples advance across system suspend on both platforms. Ingress, scheduling, migration, and lane retention
use the same protocol clock for local deadlines. Wall-clock adjustments cannot extend packet retention or prematurely
expire fresh packets. On other platforms, suspend behavior follows the platform clock used by Go. These local deadline
values have an arbitrary epoch and are never compared with wall time or passed to socket deadline APIs.

Go runtime timers and socket deadlines can use a clock that pauses during system suspend. At normal Ping scheduling
wakes, a lane compares protocol elapsed time with runtime elapsed time. A gap exceeding one second aborts the old
generation and discards its unacknowledged TCP bytes. Pending client preparation checks the same gap once per second and
cancels an obsolete attempt. These comparisons allow scheduling delays inside a clock sample. When both clocks advance
during suspend, ordinary expired budgets provide recovery instead. This is not an OS network-change callback. Detection
waits for the next scheduled wake, which can be up to the 15-second idle Ping interval after resume on a platform whose
runtime timers pause. Process suspension, background execution restrictions, and display-off behavior are separate from
system suspend. WireHop does not provide a native Android or iOS lifecycle integration.

#### Ping and Pong

Each lane permits one outstanding ping. A valid pong echoes its ID. The sender retains its send timestamp locally rather
than transmitting it for the peer to echo. Matching the ID retrieves that timestamp and supplies the same four times
used for RTT and clock mapping. A queued request cannot accept a pong until the carrier writer has recorded its send
time. Zero is a valid timestamp, so a separate state records whether the request has been built. A matching pong can
arrive before the local write-completion callback, and a late callback cannot restore a completed request or change a
newer request. The inactivity timeout starts only after the complete ping frame is written to the carrier. While the
pong remains pending, valid received frames extend the budget. Ten seconds without receive progress fails the
generation. Timing requests use a 1-second interval during local Data writes, including padding, and exponential idle
backoff capped at 15 seconds. Receive-only activity does not restore the active cadence, and an outstanding Ping can
defer the next exchange.

Parsing a matching Pong completes that lane-local exchange without waiting for scheduler publication. It can update
clock mapping and ordinary RTT, but it cannot raise the minimum or acquire a Data pause. A separate one-slot Pong queue
preserves responses when the ordinary control queue is full. The writer prefers Pong at the start of each eight-control
burst and ordinary controls within the remaining budget. Ready Data gets a turn after eight controls. A paused store
remains gated without blocking control writes. RTT calibration phases end a control batch so their timestamps are
sampled near carrier exposure. A phase that expired while queued is skipped without failing the lane.

A peer cannot issue its next Ping until it receives the previous Pong. That response has already left the reserved queue
even if the local write has not returned. Another Ping while the queue is occupied violates the one-outstanding request
rule and fails the generation instead of silently discarding a response.

#### Coordinated RTT calibration

Coordinated RTT calibration uses an independent, client-owned session transaction. At most one operation owns Data gates
across all lanes. Repeated requests for the same generation coalesce. When preparation starts, each endpoint enrolls its
current directional primary. The client includes its primary directly, and the server sends `INCLUDE_LANE` on its
primary without waiting for a separate timing-refresh decision. Each accepted target exchanges Begin, Ready, Probe,
Reply, and Result on its actual carrier, using the same operation ID and session pause. A positive Ready acknowledges
that carrier's membership and the shared session prefix proof. The server waits for Begin on every locally enrolled
target before sending any positive Ready. The client waits for Ready on every enrolled target before sending any Probe.
These barriers prevent a faster connection from completing the transaction before a slower connection announces its
membership, even when the initial Begins arrive out of order. The cohort cannot grow after timing begins. An empty
unrequested standby does not participate in the timed exchange. Every session lane's committed Data prefix must still
drain to remove the session's own load from shared bottlenecks.

##### Calibration exchange

The calibration exchange proceeds as follows.

1. The client reserves the session operation, requests its local ingress cut, and sends Begin immediately on each
   enrolled carrier. Begin requests preparation without asserting that the client's prefix has already drained
2. Each endpoint pauses new ingress admission and drains accepted ingress, scheduler-held packets, and queued
   application Data. It then closes its Data gates and awaits cumulative lane progress reports covering every committed
   prefix. The server also sends `INCLUDE_LANE` on any different directional primary and waits for Begin on every
   enrolled carrier before sending Ready on each target's actual carrier. Client preparation proceeds concurrently
3. Only after its local prefix proof and every target's Ready arrive does the client seal the cohort and queue each
   target's Probe. Each target's writer samples `t1` and sends Probe on that actual carrier
4. The server samples `t2` when parsing Probe and `t3` when its writer builds the corresponding Reply. A positive Reply
   hold promises continued session Data quiescence from `t3` until that fixed remaining budget expires
5. The client samples `t4`, validates `RTT = (t4 - t1) - (t3 - t2)`, applies a usable sample, and sends Result on that
   same carrier. The server reconstructs and independently checks only samples marked valid. Client Data resumes after
   every target's Result completes its carrier write. Server Data resumes after every target's Result is applied or
   rejected

Concurrent targets sample their actual carriers independently within the original fixed pause. One target's completion
cannot release another target's quiet promise, and adding a target during preparation cannot extend the operation or its
captured pause deadline. An unsolicited carrier cannot supply another target's timestamps or inherit its RTT.

The client retains `t1` when sending Probe, and the server records it from that Probe. The only timestamps in Reply are
`t2` and `t3`. The operation ID, carrier generation, and expected phase identify the retained sample.

A server that is busy, cooling down, or unable to queue a new drain sends a negative Ready on each requesting lane while
the rejected ID remains the latest. Each lane needs its own response so the client can release the pause without waiting
for the transaction timeout. A negative Ready retires only its target. Remaining ready targets proceed regardless of
response order without extending the captured deadline or bypassing the local prefix proof. If the server cannot queue
its primary's `INCLUDE_LANE`, it removes that unannounced member so the other carriers can still prepare. The client can
still enroll that carrier with its own Begin before timing starts.

If the server cannot enqueue a Reply, it retires only that target. No Reply reached the carrier writer, so that target
has not exposed a hold promise. Other targets retain their existing promises, and the client's independent Probe promise
remains in force. A Reply that reached the writer still retains its fixed promise after an ambiguous write failure.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    opt Server suggests a new operation
        S->>C: HINT on the requested carrier
    end
    C->>C: Reserve operation and request local pause
    C->>S: BEGIN(id) on each enrolled carrier
    par Client preparation
        C->>C: Drain accepted work, close Data gates, await parsed prefixes
    and Server preparation
        S->>S: Pause admission, drain accepted work, enroll directional primary
        opt Another directional primary needs enrollment
            S->>C: INCLUDE_LANE(id) on that carrier
            C->>S: BEGIN(id) on that carrier
        end
        S->>S: Await every target BEGIN and parsed prefixes
    end
    alt Client withdraws outstanding preparation before building any PROBE
        C->>C: Resume Data
        C->>S: Best-effort CANCEL(id) on any current lane
        S->>S: Release matching preparation
        Note over C,S: CANCEL can cross BEGIN, INCLUDE_LANE, or READY
    else Server withdraws before building any positive READY
        S->>S: Resume Data
        S->>C: Best-effort CANCEL(id) on any current lane
        C->>C: Release matching preparation before the first PROBE
    else Timed exchange
        S->>C: READY(id, 1) on each accepted carrier
        Note over C,S: Require local proof and all READY frames
        C->>C: Seal the prepared cohort
        Note over C,S: Continue independently on each actual carrier
        C->>S: PROBE(id, t1, remaining hold)
        S->>C: REPLY(id, t2, t3, remaining hold)
        C->>C: Validate and apply or reject the actual carrier's RTT
        C->>S: RESULT(id, valid, t4)
        S->>S: Independently validate and apply or reject RTT
        C->>C: Resume after every target RESULT finishes writing
        S->>S: Resume after every target RESULT finishes processing
    end
    Note over C,S: A fixed local deadline also reopens Data gates
```

Both endpoints have already drained before `t1`, so the timed request cannot encounter the session's undrained Data
prefix. Subtracting server processing time alone would not remove queueing encountered before the request reaches the
server. Prefix proof establishes peer parsing of committed Data, not acknowledgment of every underlying TCP segment.
Protocol controls, transport control traffic, and retransmissions can still occur. The resulting measurement bounds new
Data commitment from this session. It does not prove that unrelated traffic or the physical path is unloaded.

##### Timeouts and retry policy

Each endpoint starts an independent eight-second deadline when it accepts the operation. Preparation and the timed
exchange share this fixed budget, twice the per-frame four-second hold limit. A delayed committed prefix can require
multiple round trips before readiness, so using the wire-hold ceiling for the whole transaction can expire a healthy
exchange. When admitting the actual local Data pause, the scheduler validates the exact target generation. A locally
requested measurement can capture a shorter deadline when its latest RTT is no higher than its validated minimum: four
times the greater of its operating RTT and latest accepted RTT, plus 100 milliseconds, clamped to 250 milliseconds
through eight seconds and to the transaction's remaining budget. An unvalidated local increase reserves the remaining
transaction budget because its first sample can describe only an intermediate stage of a changing path. A peer-requested
measurement also reserves the remaining budget at either endpoint because the peer can observe an RTT increase before a
fresh local sample arrives. Neither an intermediate sample nor an old local estimate safely bounds the requested
preparation. The captured deadline never extends after admission. A client measuring a low-delay target from local
evidence can reopen its own Data gate after 250 milliseconds despite a stalled standby, without falsely validating the
minimum RTT. These bounds are independent of the ten-second Ping failure and carrier-write timeouts. Multiple carrier
round trips and any drain wait must fit the budget, so a live lane may still be unable to complete an active
measurement. Probe and Reply advertise remaining budgets in whole microseconds, capped at the four-second wire-hold
limit. The adjusted RTT must be strictly below the Reply budget, and the complete client-side span must be strictly
below the Probe budget. Reversed timestamps, unsafe arithmetic, expired budgets, revoked prefix proof, and changed
target generation reject the evidence. Exactly zero adjusted RTT retains the one-microsecond quantization floor. The
scheduler checks transaction ownership and prefix proof again when applying a queued result. A full event queue rejects
publication rather than claiming that the controller applied the sample.

A generation change can invalidate preparation even while the request to pause Data is queued. Before a client writer
builds a Probe, expiry or loss of prefix proof releases the client's Data gates. If a Begin may have reached the server
and the server has not declined every such target, the client then attempts one Cancel over any available lane. A queued
Probe cannot start after release.

Before any writer builds a positive Ready, the server withdraws if it loses prefix proof or cannot queue a required
Ready. It reopens Data and attempts one Cancel on any available lane. A queued Ready cannot then start. Once a writer
builds a positive Ready, a Probe may be in flight even if the write fails, so the server can no longer withdraw on its
own. A later Ready queue failure retires only the affected target. If either endpoint cannot queue or deliver Cancel,
the peer's independent deadline still bounds its pause. Each endpoint charges its actual pause time.

Once a writer builds any Probe, the client cannot cancel the operation. Each endpoint holds the pause until every target
completes or its fixed local deadline expires. An exposed Probe or positive Reply retains its promise after an ambiguous
write failure or lane cancellation. Missing phases cannot extend a pause. Session shutdown releases the operation
immediately. Old completions cannot release a newer operation. Failure to measure is not a connection-liveness failure.
Ordinary carrier errors still follow normal lane teardown.

A server that wants a refresh outside an operation sends a throttled Hint without pausing Data. The client decides when
to start. Every local attempt is followed by at least five seconds without another attempt and a quiet interval of at
least 49 times its actual supply pause duration, measured from pausing ingress admission until every current store and
ingress reopen. Waiting for discovery does not incur pause cost. This bounds recurring pause cost to at most two percent
in the runtime clock. End-to-end throughput loss can be higher. An inner transport can time out while feedback waits
behind the pause and may need additional time to rebuild its congestion window after Data resumes. This is a local
controller policy, not a wire requirement. Low RTT samples from ordinary traffic can still lower the minimum between
calibrations.

During preparation the server uses `INCLUDE_LANE` for additional refresh requests. Only its directional primary must
enroll before readiness. An optional request joins the same pause when its Begin arrives before timing starts. An
`INCLUDE_LANE` delayed beyond that operation cannot start another pause, even after cooldown. Including both directional
primaries lets them calibrate independently before the shared cost governor starts its quiet interval, even when one
controller has not yet requested a refresh. Unrequested carriers receive no incidental calibration. Each target still
requires its own valid timestamps, unchanged generation, and live prefix proof. Late requests and targets that cannot
finish within the original pause must wait for fresh eligible evidence after cooldown.

##### Draining accepted work

During preparation, already accepted work drains on the existing healthy primary within hard memory limits. An absent or
unhealthy primary permits ordinary selection of a usable lane. Scheduler-held pending and preempted packets belong to
the cut, as do accepted control and transport packets in ingress and transmission queues. Only queued padding can remain
outside the prefix proof behind a closed Data gate. Every retained packet keeps its original deadline. An active
capacity-discovery period finishes before the admission pause begins. Pending admission prevents fresh discovery
periods, while existing periods retain their duration, padding allowance, and cooldown. Preparation can expire while
waiting for discovery. Begin may already be queued or sent, but no timed Probe can start until both preparations finish.
The endpoint waiting for discovery does not pause Data prematurely. Once paused, capacity padding cannot start.

Ingress reads and acceptance register under the pause mutex. The pause interrupts the current read through its own
context without canceling ingress. Every returned packet, including a successful prefix returned with cancellation,
joins the accepted cut before the scheduler can close Data gates. Finishing the read wakes the scheduler even when no
packet arrived. New reads wait until the matching operation resumes admission. The reader reuses one context between
pauses and replaces it after interruption. Every completed ingress read retains its original lifetime and queue
residence. No deadline is renewed. The local endpoint reads UDP directly. The remote endpoint's per-family background
reader can complete one vector of at most sixteen datagrams before blocking on its unbuffered handoff to ingress. Those
datagrams remain outside the accepted cut until that handoff completes. Other unread datagrams can accumulate in the
existing kernel UDP receive queue, whose capacity is unchanged. That queue can overflow during a supply pause. Both
kernel residence and a remote reader's blocked handoff precede ingress acceptance and are not included in the relay
packet lifetime. Relay deadlines therefore do not bound total packet age from kernel arrival. The client retains the
same ingress owner across session replacements.

Data commitment and Data gate closure use the same store mutex. A carrier registered during preparation inherits supply
provenance and drain credit before becoming eligible. Once the operation is quiet, a new carrier also inherits its
closed Data gate. Replacing, removing, or abandoning any generation revokes prefix proof because discarding a prefix
does not prove that the peer parsed it. Revocation does not retract an exposed quiet promise. Expiry maintenance, Lane
progress reports, Ping/Pong, and other controls continue independently. Drain preparation runs outside the carrier
writer, so it cannot prevent control progress. RTT calibration phases use the ordinary bounded control queue. Saturation
before exposure drops the attempt. Saturation after a promise leaves expiry responsible for bounded recovery.

WireGuard handshake and cookie packets use Data frames and therefore share this bounded supply pause. No packet lifetime
is extended. A packet can still expire during draining on a slow or failed path. Completed reads and accepted queued
application Data drain before intentional Data quiescence instead of being held throughout the clock exchange. Expiry
maintenance continues and reclaims queued work. Resume provenance protects delivery-rate sampling from the artificial
pause.

##### Refresh triggers

Locally triggered refresh requests require measured delivery capacity and a newly accepted ordinary timing sample. Both
its processing-adjusted RTT and the operating RTT average must yield feedback cycles longer than the four-cycle time
horizon used to calculate the delivery window. Each cycle includes routed return feedback and 25 milliseconds of
reporting headroom. The committed-flight horizon uses minimum RTT. Reports update capacity and credit without requesting
a refresh from historical timing, and validated proofs do not initiate another request. A new low RTT therefore prevents
old queue delay in the average from requesting a pause. This first comparison occurs before conversion to bytes. Fresh
RTT can include queueing and does not prove insufficient byte credit or changed physical propagation.

A Ping can follow a complete committed flight, so the controller also models that flight's serialization and one
unloaded feedback cycle. If `H` is the four-cycle time horizon, `C` is one minimum-RTT feedback cycle, and `B` is the
recent accepted capacity in bytes per second, the expected loaded cycle is `H + 4096 * 1000000 / B + C` microseconds.
This includes the sampling allowance at every rate. If either fresh or smoothed feedback fits this expected cycle, the
evidence is ambiguous. A rate decline alone cannot distinguish increased propagation from temporary loss or queueing.
The controller delays the first ambiguous calibration by 49 times the estimated pause, capped at 49 times the
four-second wire-hold limit. Both feedback observations exceeding the expected cycle bypass this delay. The same recent
estimate controls flight credit and its queue explanation. An expired startup burst cannot make a stable queue appear
unexplained. Falling window-limited throughput can enlarge the expected loaded cycle, but the fixed ambiguity start and
four-second cost cap still make calibration eligible within 196 seconds. This prevents permanent suppression even when
bulk traffic only starts after the path has changed and no earlier high capacity is known. Clean feedback within the
original time horizon clears the ambiguous interval, avoiding an unnecessary pause when a new burst follows natural
queue relief. Another valid ordinary sample, session admission, and successful exchange are still required. This is a
heuristic with a recovery-delay tradeoff, not proof that propagation stayed unchanged. The recurring governor charges
actual pause duration separately. The estimated first-attempt budget is not an absolute short-flow throughput guarantee.

Retries require another accepted ordinary sample and are separated by at least the default one-second active Ping
interval. Outstanding exchanges, event delivery, and idle backoff can extend that wait. The session transaction deadline
and cost-based quiet interval bound interruption independently. A successful refresh records the current delivery rate
and operating RTT after applying the new propagation floor. Subsequent accepted rate updates raise that capacity
reference, and valid ordinary timing observations lower the RTT reference as the average converges. These improvements
update references even when cooldown or horizon checks suppress a request. Another local attempt requires a rate
decrease exceeding 25 percent from that reference or an RTT increase of at least the greater of 50 milliseconds and one
quarter of the minimum. A rate increase or falling RTT alone does not request another proof. A server Hint can trigger
client measurement without client capacity evidence. In-flight request suppression still applies, and later low samples
do not cancel already queued requests because a peer demand can describe a different outbound condition. Failed or
unusable exchanges preserve eligibility for a later retry. A successfully applied measurement replaces the minimum
without pulling the ordinary RTT average down merely because the session temporarily emptied its own queues.

## Protocol design tradeoffs

### Transport and relay responsibilities

The kernel TCP implementation controls congestion, retransmission, and ordered stream delivery. WireHop controls
application retention, packet freshness, lane selection, and bounded recovery across streams. Its parsing-delivery
window bounds committed application work while the kernel independently enforces its congestion and receive windows.
These controls observe different boundaries, particularly when a reverse proxy terminates TCP between the relay peers.

Hard lane and process retention limits can constrain goodput when a path's bandwidth-delay product exceeds the allowed
unreported work. Increasing those limits also increases retained memory and the amount of stale work that a failed
generation can leave behind. Increasing the configured lane count does not enlarge the shared process budget or combine
the capacity of paths used by the single transport primary.

### Frame identity and expiry

The common header packs type and length into a two-byte base with one optional extension byte. Ordinary MTU-sized frames
need only the base. Tiny control contents use the same two-byte base, trading one byte against a uniform common read and
the smaller MTU envelope. Data metadata remains stateless across frames and carrier generations, allowing duplicate and
migrated packets to keep their original identities and deadlines without resetting a decoder dictionary.

The Data layout byte locates both integers and the datagram without scanning continuation bits. Whole-byte widths retain
the full packet ID and deadline range while keeping ordinary frames small. Deltas against a previous frame would tie
decoding to carrier-local state and require new size accounting when a packet moves to another lane.

Direction-local packet IDs identify duplicates independently of WireGuard receiver indices, counters, and key lifetimes.
The same identity scheme covers transport data, handshakes, and cookie replies. A lane-local implicit sequence cannot
identify a duplicate sent through another carrier. WireGuard's public fields are unauthenticated input to WireHop and do
not replace relay packet identity.

Absolute sender deadlines include startup, ingress, writer, and carrier delay. A relative lifetime that starts when the
receiver parses a frame would give bytes trapped in TCP another full lifetime. Clock mapping preserves the original
expiry while allowing bounded uncertainty between endpoint clocks.

### Feedback and timing

Lane progress reports acknowledge peer parsing and release an exact retained FIFO prefix. The same feedback supplies
flight credit, delivery-rate samples, and proof that a measurement's committed Data prefix has drained. Local write
completion and kernel TCP acknowledgments cannot establish these application-level facts. A cumulative byte field is
unnecessary because retained descriptors reconstruct the acknowledged bytes from the cumulative Data count.

Report delay records receiver-side waiting before the carrier write. The scheduler discounts that wait and estimated
return propagation when scoring retained work. Reports may travel over an alternate lane, so they explicitly identify
the lane generation whose parsing progress they report. The flight window covers feedback return time and reporting
allowance as well as forward delivery. It is separate from the kernel TCP congestion window and remains bounded by store
and process retention limits.

Delivery-rate sampling preserves whether the application supplied enough work to exercise the path. Idle traffic and
intentional measurement pauses can produce lower observed rates without establishing lower path capacity. The same
application-limited sampling principle is described in the
[BBR congestion-control draft](https://datatracker.ietf.org/doc/html/draft-ietf-ccwg-bbr-07#section-4.1.1).
WireHop bounds each rate sample by its corresponding send interval to limit feedback-compression artifacts.

A Ping identifies one outstanding lane-local request. Its sender retains the writer's send time locally, and Pong
carries only the matching ID and the peer's receive and send times. This supplies the four timestamps needed for RTT and
clock mapping without sending a timestamp merely to have it echoed. The calculation follows the four-timestamp model in
[RFC 5905](https://www.rfc-editor.org/rfc/rfc5905.html#section-8).

Only the Ping initiator completes the ordinary sample. The responder obtains its own ordinary samples by initiating its
own Ping. During RTT calibration, the server also validates the complete sample after receiving a valid Result's `t4`,
so Probe carries `t1` and both endpoints retain it under the operation's ID, carrier generation, and phase. Reply does
not repeat that timestamp.

Ping maintains liveness and ordinary timing without pausing Data. Dedicated RTT calibration phases coordinate a bounded
session-wide drain before raising the minimum RTT. Raising that minimum from queued samples would enlarge flight credit
and could reinforce the same queueing. Draining only one lane would leave other lanes in the session able to load a
shared bottleneck. The operation therefore retains explicit preparation, prefix proof, generation ownership, and fixed
pause deadlines.

### Scheduling and carrier boundaries

Each direction keeps a stable transport primary and promotes a path with demonstrated additional capacity. WireGuard
ciphertext hides inner flow identity, so packet striping across unequal paths can reorder one inner TCP flow. Multiple
lanes provide measured selection and independent recovery streams. Their configured count does not imply aggregate
physical capacity. Control duplication and bounded transport migration use cross-lane packet identity without imposing a
receiver reorder queue.

Capacity discovery uses padding because an idle alternative cannot demonstrate bulk delivery capacity from timing
requests alone. Discovery is bounded, subordinate to useful traffic, and disabled when healthy lanes all share one path
group. Padding consumes carrier bandwidth and flight credit even when its memory is shared.

TCP provides reliable ordered bytes, as specified in
[RFC 9293](https://www.rfc-editor.org/rfc/rfc9293.html#section-2.2). A lost byte blocks later Data and control frames in
that carrier. Independent lanes isolate that stream ordering, but cannot make a stalled lane skip missing bytes. An
unreliable carrier such as [QUIC DATAGRAM](https://www.rfc-editor.org/rfc/rfc9221.html) requires UDP reachability and
changes the deployment boundary.

WebSocket client masking remains mandatory over TLS under
[RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.3). WireHop disables compression and coalesces only
frames already ready for writing. Complete frames buffered within the current WebSocket message require no blocking
operation or per-call cancellation callback. Reads that need more bytes retain cancellation for that call, including
when the initial `CLOCK_SYNC` and later frames use different contexts.

## CLI model

WireHop receives runtime configuration from command-line flags. The client and server read authentication tokens from
the `WIREHOP_TOKEN` environment variable so that they do not need to appear in process arguments. Direct forwarding does
not use the WireHop admission protocol and therefore does not read a token.

`wirehop version` and `wirehop --version` write the binary's version, or `devel` for an unversioned local build, to
standard output and exit with status `0`.

### Command options

Use `wirehop help client`, `wirehop help server`, or `wirehop help forward` to inspect the options for one command. Each
flag can occur once unless marked repeatable.

| Flag | Client | Server | Forward |
| --- | --- | --- | --- |
| `--listen` | Local UDP address | Carrier URL, repeatable | Local UDP address |
| `--target` | Remote WireGuard endpoint | Unavailable | Remote WireGuard endpoint |
| `--lane` | Carrier declaration, repeatable up to 16 times | Unavailable | Unavailable |
| `--allow-target` | Unavailable | Exact WireGuard endpoint, repeatable | Unavailable |
| `--reserved` | Optional translation | Unavailable | Optional translation |
| `--tls-server-name` | Optional TLS hostname override for every secure lane | Unavailable | Unavailable |
| `--tls-cert` and `--tls-key` | Unavailable | Required for secure listeners | Unavailable |
| `--allow-insecure` | Required for plaintext lanes | Required for plaintext listeners | Unavailable |
| `--fwmark` | Optional Linux carrier and DNS socket mark | Unavailable | Optional Linux upstream UDP and DNS socket mark |

The client requires `--listen`, `--target`, and at least one `--lane`. The server requires at least one `--listen` and
one `--allow-target`. The forwarder requires `--listen` and `--target`.

The client and forward `--listen` values are IP-literal endpoints with an explicit port. Port `0` requests a dynamic
port. IPv4-mapped IPv6 and multicast listen addresses are rejected. The `client --target`, `server --allow-target`, and
`forward --target` values use the canonical logical target policy and may contain an IP literal or ASCII hostname with
an explicit, nonzero port. The client and forward `--reserved` values decode to exactly three bytes, must not be all
zero, and affect only the local UDP boundary.

### Client lanes

A lane declaration is either a carrier URL or a structured fixed-resolution declaration:

```text
wss://relay.example.com/_wirehop
url=wss://relay.example.com/_wirehop,resolve=203.0.113.10
```

IP literals used as client lane destinations or fixed `resolve` results must be unicast addresses. Unspecified,
multicast, and IPv4 limited broadcast addresses are rejected before startup.

The structured form is one CSV record containing exactly one `url` field and one `resolve` field in either order. CSV
quoting permits a URL field to contain a comma. `resolve` accepts one unbracketed IPv4 or IPv6 address without a port or
zone. IPv6 link-local addresses are not accepted as fixed results because they require a zone. Every client lane URL
requires a nonempty host. A structured declaration requires that host to be a hostname, and its effective port remains
the socket destination port. The fixed IP does not replace the HTTP Host, TLS SNI, certificate hostname, scheme, or
WebSocket path.

Every `--lane` occurrence creates an independent lane and TCP connection in the same session. The CLI preserves
identical declarations. Identical canonical URLs with the same resolution belong to one path group, while different
fixed resolutions belong to different groups.

### Server listeners

Every configured listener must have a distinct canonical bind address. Different schemes or WebSocket paths cannot
declare the same local address as separate listeners.

The server validates all options, loads the TLS key pair when required, and binds every configured listener before
serving any of them. All listeners share one startup deadline. Listener hostname lookup failures, including missing
records, use the bounded initial DNS retry policy. Each lookup is also limited by the remaining shared budget. Local
bind failures such as an occupied port, insufficient permissions, or an unavailable local address fail immediately.
Failure or cancellation during preparation closes all sockets already prepared. Once serving, a terminal listener
failure stops the remaining listeners and the server process. One configured TLS key pair serves all `tls://` and
`wss://` listeners. Listener URLs may omit the host to bind a wildcard address, but they still require an effective
nonzero port. Shutdown cancels and waits for active raw-stream and hijacked WebSocket handlers before the command
returns.

### Forwarder startup

The forwarder binds its local listener before resolving its target and opening upstream UDP sockets. A fixed-port
startup is silent. With port `0`, the selected address is printed only after target preparation succeeds.

## Default resource and timing limits

WireHop uses built-in defaults for resource limits and timing policies. The CLI provides no overrides for them.

### Packet and resource limits

| Resource | Default |
| --- | ---: |
| Maximum configured lanes per client session | 16 |
| Maximum stable lane IDs per server session | 16 |
| Retained plus in-progress server sessions | 1024 |
| Pending unauthenticated admissions across all listeners | 512 |
| Creation replay nonces | 65,536 |
| Requested receive buffer per local or target UDP socket | 4 MiB, subject to operating system limits |
| Session ingress queue per direction | 4096 packets and 4 MiB |
| Combined transmission store per lane direction | 65,536 packets and 32 MiB |
| Ordinary unsent admission per lane direction | 50 ms of estimated parsing-delivery rate, with a 16 KiB floor and one empty-queue large-frame allowance |
| Aggregate retained relay work per client process | 131,072 packets and 256 MiB |
| Aggregate retained relay work per server process | 262,144 packets and 256 MiB |
| Deduplication window per session direction | 1,048,576 packet IDs, up to 128 KiB allocated on demand |
| Ordinary internal-control queue per lane direction | 64 pending frames |
| Scheduler events per session direction | 256 pending events |
| Client TLS session cache | 64 entries scoped by carrier role, scheme, and socket endpoint |

### Timing and traffic policies

| Policy | Default |
| --- | ---: |
| Authentication timestamp skew | 2 minutes |
| First-hop DNS and TCP connection establishment | 30 seconds |
| TLS handshake, HTTP CONNECT, and SOCKS tunnel preparation | 10 seconds per stage |
| Raw request writing, raw joins, and HTTP request writing | 10 seconds |
| HTTP header reading and first clock-sync frame | 10 seconds |
| Authenticated creation response including target preparation | 30-second target lookup plus 10-second response budget |
| WebSocket server hello after Upgrade | 10 seconds |
| Session creation attempt per candidate lane | 2 minutes, covering dial, target lookup, and six handshake budgets |
| Server listener preparation, shared across all listeners | 30 seconds |
| Initial and runtime target DNS lookup | 30 seconds |
| Initial DNS backoff for server listeners and forward targets | 1 second initial ceiling, 5 seconds maximum ceiling, full jitter |
| Preparation failure reporting | 30-second quiet window, then at most one warning per minute on failed attempts |
| Detached-session reconnect grace | 2 minutes, subject to capacity eviction |
| WireGuard handshake and cookie packet lifetime | 5 seconds |
| WireGuard transport packet lifetime | 5 seconds |
| UDP delivery operation | 1 second |
| Lane progress trigger | 256 Data frames, 256 KiB, or RTT/4 clamped to 1 to 25 milliseconds |
| Deadline-risk abandonment check while work exists | 25 milliseconds |
| Ping interval and timeout | 1 second active, idle backoff to 15 seconds, and 10-second receive inactivity timeout |
| Complete carrier write operation | 10 seconds |
| WebSocket control-frame read or write | 5 seconds per operation, enforced by the WebSocket library |
| Maximum clock-sample uncertainty | 5 seconds |
| Resume clock-gap tolerance | 1 second |
| Pending preparation resume check | 1 second, only while dialing or admitting |
| Initial lane RTT and delivery rate | 100 milliseconds and 1,000,000 bytes per second |
| Reconnect backoff and stability reset | 100 milliseconds initial, 5 seconds maximum, reset after 30 seconds healthy |
| Local `CLOSE_SESSION` write | 200 milliseconds |
| Normal WebSocket closing handshake | 200 milliseconds per lane, in parallel after the local write attempt |
| TCP keepalive | Disabled on carrier sockets. WireHop owns lane liveness |

The ping timeout starts after the request is written. Valid data and control frames extend its receive inactivity budget
while the matching Pong waits behind earlier TCP data or retransmissions. A delayed Pong still has to match the
outstanding identifier before its locally retained send timestamp can update the clock mapping. Once receive progress
stops, the pending ping expires within ten seconds. The write budget bounds the complete operation, and partial byte
progress does not renew it. This permits multi-second retransmission and slow batches while keeping failure detection
bounded. Packet freshness remains independent of connection tolerance. These defaults are operating policies, not
guarantees that every recoverable network outage completes within ten seconds.

WireHop Ping and Pong are binary application frames. WebSocket protocol Ping, Pong, and Close frames are handled by the
WebSocket library, which bounds each control-frame read and write to five seconds. WireHop imposes the shorter
[closing handshake budget](#carrier-teardown) on orderly shutdown. A reverse proxy's WebSocket Ping can therefore
encounter a shorter failure budget than WireHop's application liveness policy. A control timeout remains a recoverable
carrier failure. Reverse-proxy idle and read/write limits are independent deployment policies.

Raw TLS handshakes finish before the server starts a fresh request-reading budget. Client WebSocket preparation has
separate limits for proxy TLS, CONNECT or SOCKS tunneling, origin TLS, HTTP request writing, response headers, and the
server hello after Upgrade. Response-header timing starts after the request is written. Creation permits 40 seconds for
response headers or a raw creation response, while joins permit 10 seconds. A WebSocket attempt also has a combined cap
covering its actual stages. The slowest supported creation route, WSS through an HTTPS proxy, fits the 2-minute
candidate cap including the first-hop dial. Faster routes retain their smaller phase-derived cap. Successful request
write deadlines are cleared before handing the upgraded connection to the relay.

DNS and TCP dialing use the standard resolver and dialer, preserving configured nameserver fallback and dual-stack
connection racing. Their budgets are independent of the short protocol-handshake limit. A five-second total lookup
deadline could expire just as a resolver begins trying its second nameserver. The lookup budget permits common fallback
sequences, but does not guarantee completion for arbitrary resolver configurations. Server listener lookups are bounded
by their shared preparation deadline instead of receiving a fresh budget for each listener.

Unauthenticated raw requests, HTTP headers, and TLS handshakes retain their short limits. Only after authentication,
replay checks, and target authorization does the server extend the raw connection or HTTP response deadline for target
preparation. The client likewise allows this longer creation response. Joins do not resolve a target and retain the
ordinary admission budget. An abandoned HTTP request cancels its target preparation. During raw-stream preparation, a
dedicated reader detects creator disconnection or premature data before the creation response. The reader is stopped and
joined before normal frame reading begins. Attempt contexts bound preparation work without becoming the lifetime of a
successful connection, listener, or retained target endpoint.

## Observability

The command follows a quiet-by-default output contract:

- Help is written to standard output and exits with status `0`
- A client whose requested `--listen` port is `0` writes the selected UDP address to standard output immediately after
  the UDP bind succeeds
- A direct forwarder whose requested port is `0` writes the selected UDP address after initial target resolution and
  target socket creation succeed
- Successful startup for a fixed-port client, a server, and a fixed-port direct forwarder, ordinary operation, and
  graceful signal-driven shutdown produce no output
- Command-line and environment validation errors write one diagnostic and a command-specific help hint to standard
  error, then exit with status `2`
- Runtime failures write one diagnostic to standard error and exit with status `1`

The client's dynamic UDP address is a bind result rather than a readiness signal. Carrier establishment continues
concurrently after it is emitted. A forwarder's dynamic address is a readiness signal for both local bind and initial
target preparation.

The client writes one timestamped structured warning when a permanently failed lane is disabled while another supervisor
keeps the client running. The warning identifies the lane occurrence, canonical URL, optional fixed resolution, and
either the local error or stable remote code and disposition. Individual lane supervisors also report prolonged
retryable instability, using a 30-second quiet window and at most one warning per minute. Briefly successful reconnects
do not reset that window. Thirty seconds of sustained service produces one recovery message if a warning was emitted and
resets the window for a subsequent outage. Local abandonment retains its specific error cause. TLS handshake failures
report local transport categories without certificate names or other peer-controlled fields. The underlying error
remains available for retry and certificate-failure classification. WebSocket close failures retain the close status
without the peer's reason text. For remote admission and relay errors, both peers use the numeric `error_code` and
`disposition_id` and the local names `error_name` and `disposition`. Terminal command errors also retain both names and
numbers without exposing the peer's diagnostic. Failed HTTP upgrades retain the status without echoing untrusted
response headers. Malformed HTTP responses use local transport error categories, preserving the underlying error for
retry and TLS failure classification without formatting the parser's raw response text.

Client session creation and forward target preparation remain quiet for their first 30 seconds. Failed attempts after
that window emit at most one warning per minute. Recovery produces one informational message only if that preparation
loop previously warned. Client warnings use configured lane context and stable remote codes instead of untrusted peer
diagnostics. Ordinary short retries do not generate warning or recovery messages.

The server writes timestamped structured text records to standard error for actionable failures that do not terminate
the process. These include post-admission protocol violations, local target-session failures, relay worker failures, and
recovered HTTP server failures. Authentication failures, malformed unauthenticated requests, capacity rejections,
routine TLS scans, connection loss, ping timeout, retryable lane failure, peer shutdown, and process cancellation are
silent. Successful clock-skew correction and session replacement without prolonged preparation are also silent. Terminal
listener or process failures are returned to the command layer and printed once instead of also being logged as
warnings. For an admitted lane, the server logs a peer-reported protocol violation by stable code and disposition. Other
peer error frames remain silent on the server. Client and server logs never include peer-controlled diagnostics, tokens,
session secrets, or packet payloads.

Temporary listener failures caused by resource pressure or an incoming connection's network error do not stop the
server. Raw stream listeners retry with a delay starting at five milliseconds and capped at one second. Cancellation
interrupts this delay. Prolonged failures use the same 30-second quiet window and one-minute warning interval as other
preparation loops. WebSocket listeners mark recoverable errors for the HTTP server's existing accept backoff. Closed or
invalid listeners still terminate their serve loop.

A terminal forwarder endpoint failure is returned to the command layer and printed once. Structurally invalid packets,
reserved mismatches, and unavailable local peers remain silent drops. Reusable UDP socket errors produce an immediate
warning and at most one further warning per minute per endpoint, including a count of suppressed errors. Message-size
errors suggest checking WireGuard and UDP path MTU. These warnings include the operation and a local socket error
category, without packet contents, peer addresses, or wrapped diagnostic text.

WireHop exposes no network metrics endpoint or stable telemetry schema. Any telemetry interface must exclude tokens,
session secrets, packet payloads, and identifying target metadata by default.

## Deployment guidance

### Session routing

All lanes of one session must reach the WireHop server process that accepted creation. Listeners in that process share
session state. Separate processes using the same token have independent session tables and target sockets. Route
additional connections and reconnects to the same instance, including when using multiple proxy addresses or IP
families. A server restart discards this state and requires session creation.

### Lane selection

The client accepts 1 to 16 lanes. Start with one when it meets reachability and throughput needs. Two identical lanes in
the same path group have independent TCP sequence spaces, so one can progress when the other stalls. Add path groups
when they provide measured capacity or independent failure recovery. The scheduler cannot infer physical independence
from the carrier scheme, server address, or IP family.

Each connection incurs its own socket and queue costs, TLS or WebSocket state where applicable, and ongoing Ping,
session control, and delivery feedback traffic. Account for CPU, memory, proxy and NAT state, and contention at shared
bottlenecks. The kernel controls congestion for each TCP connection independently. WireHop cannot couple their
congestion windows or guarantee fairness across parallel connections.

Paths with different RTTs or loss patterns can increase packet reordering and lower inner TCP goodput compared with a
single path.

Mobile carriers may make WSS or TLS more reachable than UDP, but IPv4 and IPv6 commonly share one radio bottleneck.
Additional lanes can increase radio wakeups, battery use, bufferbloat, and synchronized disruption during mobility.
Mobile deployments should start with one lane and add a second only for measured benefit or an independent failure
domain.

Wi-Fi lanes commonly share one wireless medium and can similarly increase latency under contention. Wired deployments
are more likely to benefit when one TCP stream cannot fill the path, a per-connection limit exists, or lanes use
independently provisioned paths. Two lanes in one path group are appropriate when single-stream stall isolation alone is
the goal.

### IPv4 and IPv6 policy

IPv4 and IPv6 are lane properties rather than separate operating modes. A session can use lanes across different
addresses, IP families, and carrier schemes.

Scheduling uses observed lane behavior and has no fixed preference for either IP family. A fixed resolution provides
deterministic address-family and server-address selection for one lane. Without one, the system resolver and connection
address selection apply, and the lane still creates only one connection.

### Carrier route exclusion

Carrier route exclusion is a deployment invariant. A client carrier connection and any DNS lookup needed to establish it
cannot depend on the WireGuard tunnel that it carries. Every carrier dial follows this order:

1. Resolve the first-hop hostname through a route-excluded resolver socket when resolution is required
2. Create the TCP socket
3. Apply route-exclusion and interface policy
4. Connect the socket
5. Apply connected-socket TCP options
6. Perform TLS or WebSocket handshakes

On Linux, a nonzero `--fwmark` applies `SO_MARK` to carrier TCP sockets before `connect` and to local DNS sockets used
by the Go resolver. Deployments on other platforms must provide external routes that exclude the DNS path and every
actual first hop, including a selected forward proxy. Every lane and every replacement connection generation applies the
same route-exclusion policy independently.

Zero, the default, skips marking. Setting `SO_MARK` requires `CAP_NET_ADMIN`, or `CAP_NET_RAW` on Linux 5.17 and later.
Non-root processes and containers need an explicitly granted capability. This option does not install policy-routing
rules.

### Direct forwarding route exclusion

A direct forwarder's upstream UDP traffic must also avoid the local WireGuard tunnel when that tunnel captures its
target route. The kernel WireGuard peer knows only the forwarder's local listen address and cannot automatically exclude
the real target. On Linux, forward `--fwmark` applies `SO_MARK` before binding every upstream IPv4 and IPv6 UDP socket
and to DNS sockets used to resolve a target hostname. The local WireGuard-facing listener remains unmarked.

The mark does not create a policy-routing rule. Deployments must provide the corresponding rule, or equivalent explicit
target and DNS routes on platforms without `SO_MARK`. Every target socket opened after a DNS refresh receives the same
socket policy.

The logical target must not route back to the forwarder's local listener. A same-port IP literal that matches the
listener is a configuration error. WireHop checks the actual bound address as well when binding selects a port or
changes the address family. For a same-port hostname, every lookup filters matching addresses before applying the
candidate limit. An answer with no usable addresses follows the normal DNS retry or refresh policy. Wildcard listeners
also exclude loopback addresses they cover. Operators must still exclude paths through other local interface addresses,
policy routing, or address translation that could return a forwarded packet to local ingress.

### Carrier overhead and MTU

The [Data layout](#data) determines the net carrier overhead for each datagram, including any omitted prefix. TCP/IP,
TLS, and WebSocket overhead depends on IP family, TCP options, record boundaries, and write coalescing. WireHop does not
modify the WireGuard interface MTU.

The WireGuard interface MTU must account for WireGuard, IP, and UDP overhead on every actual UDP leg, including the
server-to-target path. Carrier framing is removed before UDP delivery and does not reduce that UDP path's payload
budget. A loopback WireGuard endpoint can hide this external constraint from automatic MTU selection, so deployments
must set an explicit interface MTU appropriate for their UDP paths.

TCP carries a byte stream and does not preserve application-write boundaries as segment boundaries, as specified in
[RFC 9293, section 3.7](https://www.rfc-editor.org/rfc/rfc9293.html#section-3.7). One WireHop frame can span several TCP
segments even when its size is below the carrier MSS. Carrier overhead affects bandwidth use and buffering, while
smaller inner packets can change loss recovery and latency. A frame need not fit into one TCP segment.

The outer TCP path still has its own PMTU and MSS constraints. TCP segmentation and reassembly carry complete WireHop
frames across that path without subtracting carrier headers from the final UDP payload budget. A broken TCP PMTU
mechanism can still stall the carrier, for example when large segments are dropped and required ICMP feedback is
blocked. Operators must diagnose that outer path rather than derive a WireGuard MTU solely from its MSS. Reverse-proxy
message limits and idle timeouts are separate carrier constraints.

Timing requests terminate at the receiving WireHop process and never cross the server-to-target UDP leg. Successful
timing exchanges therefore do not establish that leg's UDP path MTU. For a 1500-byte UDP path without additional IP
headers, the WireGuard interface MTU limit is 1440 bytes over IPv4 or 1420 bytes over IPv6. These limits subtract the
20-byte or 40-byte IP header, the 8-byte UDP header, and 32 bytes of WireGuard overhead. An explicit MTU of 1420 fits
both families when all actual UDP legs support at least 1500 bytes.

Direct forwarding adds no WireHop framing and does not change the WireGuard datagram length. It still crosses a
userspace UDP boundary, but its MTU requirement is the native IP and UDP path to the target rather than a TCP-based
carrier path.
