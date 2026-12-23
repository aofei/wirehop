package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"math"
	"net"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aofei/wirehop/internal/lanespec"
	"github.com/aofei/wirehop/internal/laneurl"
	"github.com/aofei/wirehop/internal/monotime"
	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/relay"
)

type notifyingClock struct {
	calls atomic.Int32
}

func (c *notifyingClock) NowMicros() uint64 {
	c.calls.Add(1)
	return 1
}

func TestLaneFailureEndsSession(t *testing.T) {
	gone := &RejectionError{Code: protocol.ErrorSessionNotFound, Disposition: protocol.SessionGone}
	for _, test := range []struct {
		name      string
		err       error
		remaining int
		want      bool
	}{
		{name: "SessionGoneWithPeer", err: gone, remaining: 1, want: true},
		{name: "SessionGoneLastLane", err: gone, want: true},
		{name: "LaneFailureWithPeer", err: ErrUnexpectedServerResponse, remaining: 1},
		{name: "CounterExhausted", err: relay.ErrCounterExhausted, remaining: 1, want: true},
		{name: "LastRejectedLane", err: ErrLaneRejected, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := laneFailureEndsSession(test.err, test.remaining); got != test.want {
				t.Fatalf("laneFailureEndsSession() = %t, want %t", got, test.want)
			}
		})
	}
	wrapped := errors.Join(errors.New("join failed"), gone)
	if !laneFailureEndsSession(wrapped, 1) {
		t.Fatal("wrapped session-gone error did not end the session")
	}
	remoteGone := &relay.RemoteError{
		Code:        protocol.ErrorSessionNotFound,
		Disposition: protocol.SessionGone,
	}
	if !laneFailureEndsSession(remoteGone, 1) {
		t.Fatal("typed remote session-gone error did not end the session")
	}
	unattached := &unattachedSessionGoneError{cause: remoteGone}
	if laneFailureEndsSession(unattached, 1) || !laneFailureEndsSession(unattached, 0) {
		t.Fatal("first-join session absence should end the session only on the last lane")
	}
	if !sessionReplacementFailure(relay.ErrCounterExhausted) ||
		!sessionReplacementFailure(unattached) || sessionReplacementFailure(protocol.ErrAuthenticationFailed) {
		t.Fatal("session replacement failures were classified incorrectly")
	}
}

func TestClassifyLaneFailureLocal(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want protocol.ErrorDisposition
	}{
		{name: "UnsupportedVersion", err: protocol.ErrUnsupportedVersion, want: protocol.RejectLane},
		{name: "InvalidInteger", err: protocol.ErrInvalidInteger, want: protocol.RejectLane},
		{name: "UnexpectedFrame", err: relay.ErrUnexpectedFrame, want: protocol.RejectLane},
		{name: "InvalidTLSRecord", err: tls.RecordHeaderError{}, want: protocol.RejectLane},
		{name: "WrongHostname", err: x509.HostnameError{}, want: protocol.RejectLane},
		{name: "UnknownAuthority", err: x509.UnknownAuthorityError{}, want: protocol.RejectLane},
		{name: "Permission", err: os.ErrPermission, want: protocol.RejectLane},
		{name: "PingTimeout", err: relay.ErrPingTimeout, want: protocol.RetryLane},
		{name: "PingIDExhausted", err: relay.ErrPingIDExhausted, want: protocol.RetryLane},
		{name: "CounterExhausted", err: relay.ErrCounterExhausted, want: protocol.RetrySession},
		{name: "EndpointFailure", err: relay.ErrEndpointFailure, want: protocol.RejectSession},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyLaneFailure(tt.err); got != tt.want {
				t.Fatalf("classifyLaneFailure(%T) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
	for _, test := range []struct {
		name string
		err  *net.DNSError
	}{
		{name: "TemporaryDNS", err: &net.DNSError{Err: "temporary", IsTemporary: true}},
		{name: "MissingDNS", err: &net.DNSError{Err: "no such host", IsNotFound: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := &net.OpError{Op: "dial", Net: "tcp", Err: test.err}
			if classifyLaneFailure(err) != protocol.RetryLane {
				t.Fatalf("classifyLaneFailure(%v) did not allow retry", err)
			}
		})
	}
}

func TestPeerErrorDisposition(t *testing.T) {
	for _, tt := range []struct {
		name        string
		disposition protocol.ErrorDisposition
		endSession  bool
		replace     bool
	}{
		{name: "RetryLane", disposition: protocol.RetryLane},
		{name: "RejectLane", disposition: protocol.RejectLane},
		{name: "RetrySession", disposition: protocol.RetrySession, endSession: true, replace: true},
		{name: "SessionGone", disposition: protocol.SessionGone, endSession: true, replace: true},
		{name: "RejectSession", disposition: protocol.RejectSession, endSession: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Keep the cause fixed to verify that only the disposition controls recovery.
			info := protocol.ErrorInfo{Code: protocol.ErrorUnavailable, Disposition: tt.disposition}
			for _, err := range []error{(*RejectionError)(&info), (*relay.RemoteError)(&info)} {
				if got := classifyLaneFailure(err); got != tt.disposition {
					t.Errorf("classifyLaneFailure(%T) = %v, want %v", err, got, tt.disposition)
				}
				if got := laneFailureEndsSession(err, 1); got != tt.endSession {
					t.Errorf("laneFailureEndsSession(%T) = %t, want %t", err, got, tt.endSession)
				}
				if got := sessionReplacementFailure(err); got != tt.replace {
					t.Errorf("sessionReplacementFailure(%T) = %t, want %t", err, got, tt.replace)
				}
			}
		})
	}
}

func TestLogDisabledLaneRedactsRemoteDiagnostic(t *testing.T) {
	spec, err := lanespec.Parse("wss://relay.example/_wirehop")
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	instance := &Client{
		config: Config{Logger: slog.New(slog.NewTextHandler(&output, nil))},
		lanes:  []clientLane{{spec: spec}},
	}
	instance.logDisabledLane(0, &relay.RemoteError{
		Code:        protocol.ErrorProtocolViolation,
		Disposition: protocol.RejectLane,
		Diagnostic:  "private diagnostic",
	})
	logged := output.String()
	for _, value := range []string{
		`level=WARN msg="relay lane disabled"`, "lane=1", "url=wss://relay.example:443/_wirehop",
		"error_code=10", "error_name=protocol_violation", "disposition=REJECT_LANE", "disposition_id=2",
	} {
		if !strings.Contains(logged, value) {
			t.Fatalf("log output %q does not contain %q", logged, value)
		}
	}
	if strings.Contains(logged, "private diagnostic") {
		t.Fatalf("log output exposed remote diagnostic: %q", logged)
	}
}

type retryLogWriter chan string

func (w retryLogWriter) Write(data []byte) (int, error) {
	w <- string(data)
	return len(data), nil
}

func TestClientSuperviseLaneReportsProlongedRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spec, err := lanespec.Parse("tcp://127.0.0.1:9")
		if err != nil {
			t.Fatal(err)
		}
		output := make(retryLogWriter, 8)
		instance := &Client{config: Config{
			Clock: monotime.New(),
			Dialer: &net.Dialer{Control: func(string, string, syscall.RawConn) error {
				return errors.New("simulated unavailable carrier")
			}},
			Logger: slog.New(slog.NewTextHandler(output, nil)),
		}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			result <- instance.superviseLane(ctx, clientLane{spec: spec, laneID: protocol.LaneID(1)},
				creationResult{}, nil, nil, nil)
		}()
		time.Sleep(29 * time.Second)
		synctest.Wait()
		if len(output) != 0 {
			t.Fatal("ordinary retries logged before the quiet window")
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if len(output) != 1 {
			t.Fatalf("prolonged lane retry messages = %d, want 1", len(output))
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(output) != 2 {
			t.Fatalf("rate-limited lane retry messages = %d, want 2", len(output))
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("superviseLane() error = %v, want cancellation", err)
		}
		for range 2 {
			if logged := <-output; !strings.Contains(logged, "level=WARN") ||
				!strings.Contains(logged, "relay lane unavailable, retrying") {
				t.Fatalf("unexpected retry diagnostic: %s", logged)
			}
		}
	})
}

func TestTLSConfigEnforcesMinimumVersion(t *testing.T) {
	configured := &tls.Config{NextProtos: []string{"custom"}, MinVersion: tls.VersionTLS10}
	instance := &Client{config: Config{TLSConfig: configured}}
	url, err := laneurl.ParseDial("tls://relay.example:443")
	if err != nil {
		t.Fatal(err)
	}
	got := instance.tlsConfig(url, url.Address())
	if got.MinVersion != tls.VersionTLS12 || got.ServerName != "relay.example" ||
		!slices.Equal(got.NextProtos, []string{"custom"}) {
		t.Fatalf("TLS config minimum and server name = %d, %q", got.MinVersion, got.ServerName)
	}
	if configured.MinVersion != tls.VersionTLS10 || configured.ServerName != "" {
		t.Fatal("TLS config input was modified")
	}
	proxy := instance.proxyTLSConfig("proxy.example", "proxy.example:443")
	if proxy.MinVersion != tls.VersionTLS12 || proxy.ServerName != "proxy.example" ||
		!slices.Equal(proxy.NextProtos, []string{"http/1.1"}) {
		t.Fatalf("proxy TLS config minimum and server name = %d, %q", proxy.MinVersion, proxy.ServerName)
	}
}

func TestTLSClientSessionCacheIsolatesEndpoints(t *testing.T) {
	configured := &tls.Config{ClientSessionCache: tls.NewLRUClientSessionCache(4)}
	instance := &Client{config: Config{TLSConfig: configured}}
	url, err := laneurl.ParseDial("tls://relay.example:443")
	if err != nil {
		t.Fatal(err)
	}

	state := new(tls.ClientSessionState)
	first := instance.tlsConfig(url, "192.0.2.1:443")
	first.ClientSessionCache.Put(first.ServerName, state)

	same := instance.tlsConfig(url, "192.0.2.1:443")
	if got, ok := same.ClientSessionCache.Get(same.ServerName); !ok || got != state {
		t.Fatal("same target endpoint did not share its TLS session cache entry")
	}

	other := instance.tlsConfig(url, "192.0.2.2:443")
	if _, ok := other.ClientSessionCache.Get(other.ServerName); ok {
		t.Fatal("distinct target endpoints shared a TLS session cache entry")
	}

	webSocketURL, err := laneurl.ParseDial("wss://relay.example:443/_wirehop")
	if err != nil {
		t.Fatal(err)
	}
	webSocket := instance.tlsConfig(webSocketURL, "192.0.2.1:443")
	if _, ok := webSocket.ClientSessionCache.Get(webSocket.ServerName); ok {
		t.Fatal("raw TLS and secure WebSocket carriers shared a TLS session cache entry")
	}

	proxy := instance.proxyTLSConfig("relay.example", "192.0.2.1:443")
	if _, ok := proxy.ClientSessionCache.Get(proxy.ServerName); ok {
		t.Fatal("target and proxy roles shared a TLS session cache entry")
	}
}

func TestAdvanceGeneration(t *testing.T) {
	generation := uint64(1)
	if err := advanceGeneration(&generation); err != nil || generation != 2 {
		t.Fatalf("advanceGeneration() = %d, %v, want 2, nil", generation, err)
	}
	generation = math.MaxUint64
	if err := advanceGeneration(&generation); !errors.Is(err, relay.ErrCounterExhausted) ||
		generation != math.MaxUint64 {
		t.Fatalf("exhausted advanceGeneration() = %d, %v", generation, err)
	}
}

func TestWaitReconnectPreservesCancellationCause(t *testing.T) {
	want := errors.New("terminal failure")
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(want)
	if err := waitReconnect(ctx, 0); !errors.Is(err, want) {
		t.Fatalf("waitReconnect() error = %v, want %v", err, want)
	}
}

func TestReconnectAttemptAfterUptime(t *testing.T) {
	for _, test := range []struct {
		name    string
		attempt int
		uptime  time.Duration
		want    int
	}{
		{
			name:    "Unstable",
			attempt: 5,
			uptime:  reconnectStabilityInterval - time.Nanosecond,
			want:    5,
		},
		{
			name:    "Stable",
			attempt: 63,
			uptime:  reconnectStabilityInterval,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := reconnectAttemptAfterUptime(test.attempt, test.uptime); got != test.want {
				t.Fatalf("reconnectAttemptAfterUptime() = %d, want %d", got, test.want)
			}
		})
	}
}

func TestSuperviseLaneTimestampsAfterPreparation(t *testing.T) {
	clock := &notifyingClock{}
	instance := &Client{config: Config{
		Clock: clock,
		Dialer: &net.Dialer{
			ControlContext: func(context.Context, string, string, syscall.RawConn) error { return ErrLaneRejected },
		},
	}}
	err := instance.superviseLane(t.Context(), clientLane{
		spec:        testLaneSpec(t, "tcp://127.0.0.1:51820"),
		laneID:      protocol.LaneID(1),
		pathGroupID: protocol.PathGroupID(1),
	}, creationResult{}, nil, nil, nil)
	// Resume detection samples once. Admission must not sample a timestamp before preparation completes.
	if got := clock.calls.Load(); got != 1 {
		t.Fatalf("clock reads before failed preparation = %d, want 1", got)
	}
	if !errors.Is(err, ErrLaneRejected) {
		t.Fatalf("superviseLane() error = %v, want %v", err, ErrLaneRejected)
	}
}

func TestSuperviseLanePreparationCancellation(t *testing.T) {
	for _, tt := range []struct {
		name     string
		delay    time.Duration
		attempts int
	}{
		{name: "BeforeDial"},
		{name: "DuringRetryAfterQuietWindow", delay: 31 * time.Second, attempts: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var output bytes.Buffer
				attempts := 0
				dialer := &net.Dialer{ControlContext: func(ctx context.Context, _, _ string, _ syscall.RawConn) error {
					attempts++
					if attempts == 1 {
						time.Sleep(10 * time.Second)
						return syscall.ECONNREFUSED
					}
					<-ctx.Done()
					return ctx.Err()
				}}
				dialer.SetMultipathTCP(false)
				instance := &Client{config: Config{
					Clock:  monotime.New(),
					Dialer: dialer,
					Logger: slog.New(slog.NewTextHandler(&output, nil)),
				}}
				configured := clientLane{
					spec:   testLaneSpec(t, "tcp://127.0.0.1:51820"),
					laneID: 1,
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tt.delay == 0 {
					cancel()
				} else {
					time.AfterFunc(tt.delay, cancel)
				}
				start := time.Now()
				err := instance.superviseLane(ctx, configured, creationResult{}, nil, nil, nil)
				if !errors.Is(err, context.Canceled) || time.Since(start) != tt.delay || attempts != tt.attempts {
					t.Fatalf("superviseLane() returned %v after %v and %d attempts", err, time.Since(start), attempts)
				}
				if output.Len() != 0 {
					t.Fatalf("canceled join logged %q, want silent shutdown", output.String())
				}
			})
		})
	}
}

func TestClientRetryCandidate(t *testing.T) {
	for _, tt := range []struct {
		name  string
		first error
		retry bool
	}{
		{
			name: "SessionGone",
			first: &RejectionError{
				Code:        protocol.ErrorSessionNotFound,
				Disposition: protocol.SessionGone,
			},
			retry: true,
		},
		{
			name: "RetryableSession",
			first: &RejectionError{
				Code:        protocol.ErrorUnavailable,
				Disposition: protocol.RetrySession,
			},
			retry: true,
		},
		{
			name: "RejectedSession",
			first: &RejectionError{
				Code:        protocol.ErrorTargetDenied,
				Disposition: protocol.RejectSession,
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			attempts := 0
			instance := &Client{
				config: Config{
					Clock: monotime.New(),
					Dialer: &net.Dialer{ControlContext: func(context.Context, string, string, syscall.RawConn) error {
						attempts++
						if attempts == 1 {
							return tt.first
						}
						return ErrLaneRejected
					}},
					SessionAttemptTimeout: time.Second,
				},
				lanes: []clientLane{{spec: testLaneSpec(t, "tcp://127.0.0.1:51820")}},
			}
			// Keep each injected error scoped to one WireHop dial, without Go's MPTCP retry.
			instance.config.Dialer.SetMultipathTCP(false)
			failures := make(chan laneResult, 1)
			candidate := instance.retryCandidate(t.Context(), 0, failures)
			want, wantAttempts := tt.first, 1
			if tt.retry {
				want, wantAttempts = ErrLaneRejected, 2
			}
			if !errors.Is(candidate.err, want) || attempts != wantAttempts || len(failures) != wantAttempts-1 {
				t.Fatalf("candidate = %v, attempts = %d, retry notices = %d, want %v after %d attempts",
					candidate.err, attempts, len(failures), want, wantAttempts)
			}
		})
	}

	t.Run("TerminalRejection", func(t *testing.T) {
		attempts := 0
		instance := &Client{
			config: Config{
				Clock: monotime.New(),
				Dialer: &net.Dialer{ControlContext: func(context.Context, string, string, syscall.RawConn) error {
					attempts++
					return ErrLaneRejected
				}},
				SessionAttemptTimeout: time.Second,
			},
			lanes: []clientLane{{spec: testLaneSpec(t, "tcp://127.0.0.1:51820")}},
		}
		instance.config.Dialer.SetMultipathTCP(false)
		failures := make(chan laneResult, 1)
		candidate := instance.retryCandidate(t.Context(), 0, failures)
		if !errors.Is(candidate.err, ErrLaneRejected) || attempts != 1 || len(failures) != 0 {
			t.Fatalf("terminal candidate = %v, attempts = %d, retry notices = %d", candidate.err, attempts, len(failures))
		}
	})

	t.Run("CancellationWhileReporting", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			attempts := 0
			instance := &Client{
				config: Config{
					Clock: monotime.New(),
					Dialer: &net.Dialer{ControlContext: func(context.Context, string, string, syscall.RawConn) error {
						attempts++
						return syscall.ECONNREFUSED
					}},
					SessionAttemptTimeout: time.Second,
				},
				lanes: []clientLane{{spec: testLaneSpec(t, "tcp://127.0.0.1:51820")}},
			}
			instance.config.Dialer.SetMultipathTCP(false)
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(context.Canceled)
			failures := make(chan laneResult)
			results := make(chan candidateResult, 1)
			go func() { results <- instance.retryCandidate(ctx, 0, failures) }()
			synctest.Wait()
			if attempts != 1 {
				t.Fatalf("blocked candidate attempts = %d, want 1", attempts)
			}
			cause := errors.New("candidate selection canceled")
			cancel(cause)
			candidate := <-results
			if !errors.Is(candidate.err, cause) || attempts != 1 {
				t.Fatalf("canceled candidate = %v, attempts = %d", candidate.err, attempts)
			}
		})
	})
}

func TestClientCreateCandidate(t *testing.T) {
	for _, parentCanceled := range []bool{false, true} {
		name := "AttemptTimeout"
		if parentCanceled {
			name = "ParentCancellation"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				instance := &Client{
					config: Config{
						Clock: monotime.New(),
						Dialer: &net.Dialer{ControlContext: func(ctx context.Context, _, _ string, _ syscall.RawConn) error {
							<-ctx.Done()
							return ctx.Err()
						}},
						SessionAttemptTimeout: time.Second,
					},
					lanes: []clientLane{{spec: testLaneSpec(t, "tcp://127.0.0.1:51820")}},
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if parentCanceled {
					cancel()
				}
				candidate := instance.createCandidate(ctx, 0)
				if parentCanceled {
					if !errors.Is(candidate.err, context.Canceled) || errors.Is(candidate.err, ErrSessionAttemptTimeout) {
						t.Fatalf("canceled candidate = %v, want parent cancellation without attempt timeout", candidate.err)
					}
				} else if !errors.Is(candidate.err, context.DeadlineExceeded) || !errors.Is(candidate.err, ErrSessionAttemptTimeout) {
					t.Fatalf("timed-out candidate = %v, want the attempt timeout and underlying deadline", candidate.err)
				}
			})
		})
	}
}
