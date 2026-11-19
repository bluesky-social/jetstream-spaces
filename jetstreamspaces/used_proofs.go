package jetstreamspaces

import (
	"crypto/sha256"
	"maps"
	"sync"
	"time"
)

type usedProofs struct {
	mu      sync.Mutex
	expires map[[32]byte]time.Time
	pruneAt time.Time
}

// Keep only fingerprints until expiry, so even a broken provider cannot cause
// an unclear exchange to resend a delegation or attestation. This is ephemeral
// replay protection, not durable authorization state.
func (m *Manager) consumeProof(proof *Authorization) bool {
	expiry, err := credentialExpiry(proof.DelegationToken)
	if err != nil {
		return false
	}
	delegation := sha256.Sum256([]byte(proof.DelegationToken))
	var attestation [32]byte
	if proof.ClientAttestation != "" {
		attestation = sha256.Sum256([]byte(proof.ClientAttestation))
		if attestationExpiry, err := credentialExpiry(proof.ClientAttestation); err == nil && attestationExpiry.After(expiry) {
			expiry = attestationExpiry
		}
	}
	p := &m.proofs
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if p.expires == nil {
		p.expires = make(map[[32]byte]time.Time)
	}
	if !now.Before(p.pruneAt) {
		maps.DeleteFunc(p.expires, func(_ [32]byte, expiry time.Time) bool {
			return !now.Before(expiry)
		})
		p.pruneAt = now.Add(time.Minute)
	}
	if previous, exists := p.expires[delegation]; exists && now.Before(previous) {
		return false
	}
	if proof.ClientAttestation != "" {
		if previous, exists := p.expires[attestation]; exists && now.Before(previous) {
			return false
		}
		p.expires[attestation] = expiry
	}
	p.expires[delegation] = expiry
	return true
}
