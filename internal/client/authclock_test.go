package client

import (
	"errors"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/aofei/wirehop/internal/protocol"
	"github.com/aofei/wirehop/internal/wsheader"
)

func TestAuthenticationClock(t *testing.T) {
	now := time.Unix(1_000, 0)
	clock := newAuthenticationClock(func() time.Time { return now })
	if got := clock.Unix(); got != 1_000 {
		t.Fatalf("Unix() = %d, want 1000", got)
	}
	clock.Observe(5_000)
	if got := clock.Unix(); got != 5_000 {
		t.Fatalf("Unix() after Observe() = %d, want 5000", got)
	}
	now = now.Add(2500 * time.Millisecond)
	if got := clock.Unix(); got != 5_002 {
		t.Fatalf("Unix() after elapsed time = %d, want 5002", got)
	}
	now = time.Unix(1_001, 0)
	if got := clock.Unix(); got != 5_002 {
		t.Fatalf("Unix() during partial rollback = %d, want 5002", got)
	}
	now = time.Unix(1_003, 0)
	if got := clock.Unix(); got != 5_003 {
		t.Fatalf("Unix() after clock caught up = %d, want 5003", got)
	}
	clock.Observe(9_000)
	if got := clock.Unix(); got != 9_000 {
		t.Fatalf("Unix() after replacement sample = %d, want 9000", got)
	}
	now = time.Unix(500, 0)
	if got := clock.Unix(); got != 9_000 {
		t.Fatalf("Unix() after backward wall-clock adjustment = %d, want 9000", got)
	}
	clock.Observe(4_000)
	if got := clock.Unix(); got != 4_000 {
		t.Fatalf("Unix() after signed correction = %d, want 4000", got)
	}
	clock.Observe(math.MaxInt64)
	now = now.Add(time.Second)
	if got := clock.Unix(); got != math.MaxInt64 {
		t.Fatalf("Unix() after overflow = %d, want %d", got, int64(math.MaxInt64))
	}
}

func TestAddUnixElapsed(t *testing.T) {
	for _, tt := range []struct {
		name    string
		base    int64
		elapsed uint64
		want    int64
	}{
		{name: "NoElapsed", base: -1, want: -1},
		{name: "CrossZero", base: -1, elapsed: 1},
		{name: "MinimumToZero", base: math.MinInt64, elapsed: uint64(math.MaxInt64) + 1},
		{name: "FullRange", base: math.MinInt64, elapsed: math.MaxUint64, want: math.MaxInt64},
		{name: "PositiveLimit", base: math.MaxInt64 - 1, elapsed: 1, want: math.MaxInt64},
		{name: "PositiveOverflow", base: math.MaxInt64, elapsed: 1, want: math.MaxInt64},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := addUnixElapsed(tt.base, tt.elapsed); got != tt.want {
				t.Fatalf("addUnixElapsed(%d, %d) = %d, want %d", tt.base, tt.elapsed, got, tt.want)
			}
		})
	}
}

func TestAdmissionAttemptWebSocketRejection(t *testing.T) {
	key := []byte("test key")
	for _, tt := range []struct {
		name              string
		signingKey        []byte
		responseNonce     protocol.Nonce
		mutate            func(*protocol.ServerHello)
		wantAuthenticated bool
		wantError         error
		wantUnix          int64
	}{
		{name: "Valid", signingKey: key, responseNonce: protocol.Nonce{1}, wantAuthenticated: true, wantUnix: 5_000},
		{name: "WrongKey", signingKey: []byte("wrong key"), responseNonce: protocol.Nonce{1}, wantUnix: 1_000},
		{
			name:              "WrongNonce",
			signingKey:        key,
			responseNonce:     protocol.Nonce{2},
			wantAuthenticated: true,
			wantError:         ErrUnexpectedServerResponse,
			wantUnix:          1_000,
		},
		{
			name:          "TamperedTime",
			signingKey:    key,
			responseNonce: protocol.Nonce{1},
			mutate:        func(value *protocol.ServerHello) { value.ServerUnixSeconds++ },
			wantUnix:      1_000,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Unix(1_000, 0)
			clock := newAuthenticationClock(func() time.Time { return now })
			attempt := admissionAttempt{
				hello:               protocol.ClientHello{Mode: protocol.HelloCreate, Nonce: protocol.Nonce{1}},
				key:                 key,
				authenticationClock: clock,
			}
			reply := protocol.ServerHello{
				Result:            protocol.ServerRejected,
				ServerUnixSeconds: 5_000,
				RequestNonce:      tt.responseNonce,
				Rejection: protocol.ErrorInfo{
					Code:        protocol.ErrorClockSkew,
					Disposition: protocol.RetryLane,
					Diagnostic:  "request timestamp rejected",
				},
			}
			if err := protocol.SignServerHello(&reply, tt.signingKey); err != nil {
				t.Fatal(err)
			}
			if tt.mutate != nil {
				tt.mutate(&reply)
			}
			headers := make(http.Header)
			if err := wsheader.SetRejection(headers, reply); err != nil {
				t.Fatal(err)
			}
			got := attempt.webSocketRejection(
				&http.Response{StatusCode: http.StatusUnauthorized, Header: headers},
			)
			if (got != nil) != tt.wantAuthenticated {
				t.Fatalf("attempt.webSocketRejection() = %v, want authenticated %t", got, tt.wantAuthenticated)
			}
			if tt.wantError != nil && !errors.Is(got, tt.wantError) {
				t.Fatalf("attempt.webSocketRejection() error = %v, want %v", got, tt.wantError)
			}
			if tt.wantAuthenticated && tt.wantError == nil {
				if _, ok := errors.AsType[*RejectionError](got); !ok {
					t.Fatalf("attempt.webSocketRejection() error = %v, want RejectionError", got)
				}
			}
			if got := clock.Unix(); got != tt.wantUnix {
				t.Fatalf("authentication clock = %d, want %d", got, tt.wantUnix)
			}
		})
	}
}

func TestAdmissionAttemptWebSocketSessionGoneFallback(t *testing.T) {
	longTermKey := []byte("long-term key")
	sessionKey := []byte("session key")
	now := time.Unix(1_000, 0)
	clock := newAuthenticationClock(func() time.Time { return now })
	attempt := admissionAttempt{
		hello:               protocol.ClientHello{Mode: protocol.HelloJoin, Nonce: protocol.Nonce{1}},
		key:                 sessionKey,
		sessionGoneKey:      longTermKey,
		authenticationClock: clock,
	}
	reply := protocol.ServerHello{
		Result:            protocol.ServerRejected,
		ServerUnixSeconds: 5_000,
		RequestNonce:      attempt.hello.Nonce,
		Rejection: protocol.ErrorInfo{
			Code:        protocol.ErrorSessionNotFound,
			Disposition: protocol.SessionGone,
			Diagnostic:  "session is not available",
		},
	}
	if err := protocol.SignServerHello(&reply, longTermKey); err != nil {
		t.Fatal(err)
	}
	headers := make(http.Header)
	if err := wsheader.SetRejection(headers, reply); err != nil {
		t.Fatal(err)
	}
	upgrade := &http.Response{StatusCode: http.StatusSwitchingProtocols, Header: headers}
	if got := attempt.webSocketRejection(upgrade); !errors.Is(got, ErrUnexpectedServerResponse) || clock.Unix() != 1_000 {
		t.Fatalf("failed upgrade with rejection metadata = %v, authentication clock = %d", got, clock.Unix())
	}
	got := attempt.webSocketRejection(&http.Response{StatusCode: http.StatusGone, Header: headers})
	if classifyLaneFailure(got) != protocol.SessionGone {
		t.Fatalf("attempt.webSocketRejection() = %v, want session gone", got)
	}
	if got := clock.Unix(); got != 5_000 {
		t.Fatalf("authentication clock = %d, want 5000", got)
	}

	for _, tt := range []struct {
		name        string
		code        protocol.ErrorCode
		disposition protocol.ErrorDisposition
	}{
		{name: "WrongCode", code: protocol.ErrorUnavailable, disposition: protocol.SessionGone},
		{name: "WrongDisposition", code: protocol.ErrorSessionNotFound, disposition: protocol.RetrySession},
		{name: "Unrelated", code: protocol.ErrorAuthentication, disposition: protocol.RejectSession},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clock := newAuthenticationClock(func() time.Time { return now })
			join := attempt
			join.authenticationClock = clock
			other := reply
			other.Rejection = protocol.ErrorInfo{Code: tt.code, Disposition: tt.disposition}
			if err := protocol.SignServerHello(&other, longTermKey); err != nil {
				t.Fatal(err)
			}
			headers := make(http.Header)
			if err := wsheader.SetRejection(headers, other); err != nil {
				t.Fatal(err)
			}
			if got := join.webSocketRejection(&http.Response{StatusCode: http.StatusGone, Header: headers}); got != nil {
				t.Fatalf("unrelated long-term rejection = %v, want untrusted", got)
			}
			if got := clock.Unix(); got != 1_000 {
				t.Fatalf("authentication clock = %d after untrusted rejection, want 1000", got)
			}
		})
	}
}
