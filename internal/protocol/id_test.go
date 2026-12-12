package protocol

import "testing"

func TestIdentifiers(t *testing.T) {
	sessionID := NewSessionID()
	if sessionID.IsZero() {
		t.Fatal("NewSessionID() returned zero")
	}

	secret := NewSessionSecret()
	if secret == (SessionSecret{}) {
		t.Fatal("NewSessionSecret() returned zero")
	}

	nonce := NewNonce()
	if nonce == (Nonce{}) {
		t.Fatal("NewNonce() returned zero")
	}
}
