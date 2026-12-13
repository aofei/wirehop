package protocol

import "crypto/rand"

const (
	// SessionIDSize is the encoded size of a session identifier.
	SessionIDSize = 16

	// SessionSecretSize is the encoded size of an ephemeral session secret.
	SessionSecretSize = 32

	// NonceSize is the encoded size of a handshake nonce.
	NonceSize = 12
)

// SessionID identifies one authenticated WireHop session.
type SessionID [SessionIDSize]byte

// SessionSecret authorizes lane joins to an established session.
type SessionSecret [SessionSecretSize]byte

// LaneID identifies one stable lane across connection generations.
type LaneID uint64

// PathGroupID identifies one session-scoped scheduling path group.
type PathGroupID uint64

// Nonce prevents replay of one authenticated handshake.
type Nonce [NonceSize]byte

// NewSessionID returns a cryptographically random session identifier.
func NewSessionID() SessionID {
	var id SessionID
	fillRandom(id[:])
	return id
}

// NewSessionSecret returns a cryptographically random ephemeral session secret.
func NewSessionSecret() SessionSecret {
	var secret SessionSecret
	fillRandom(secret[:])
	return secret
}

// NewNonce returns a cryptographically random handshake nonce.
func NewNonce() Nonce {
	var nonce Nonce
	fillRandom(nonce[:])
	return nonce
}

// IsZero reports whether the session identifier is unset.
func (id SessionID) IsZero() bool {
	return id == SessionID{}
}

// IsZero reports whether the lane identifier is unset.
func (id LaneID) IsZero() bool {
	return id == 0
}

// IsZero reports whether the path group identifier is unset.
func (id PathGroupID) IsZero() bool {
	return id == 0
}

// fillRandom fills value with a cryptographically secure, nonzero random value.
func fillRandom(value []byte) {
	for {
		rand.Read(value)
		for _, current := range value {
			if current != 0 {
				return
			}
		}
	}
}
