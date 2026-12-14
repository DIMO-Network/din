// ERC-1271 fallback verification with its abuse guards. Every attestation
// whose signature is not a matching 65-byte EOA signature falls through to a
// synchronous isValidSignature eth_call against the single RPC_URL — and the
// call target (event.Source) comes from the caller-controlled payload, so
// without guards one authenticated caller spraying attestations turns the RPC
// endpoint into a platform SPOF (scale review #3). Three layers bound it:
// a TTL'd result cache (retries never re-call the chain), singleflight
// (concurrent identical verifications collapse to one call), and a concurrency
// cap (a spray of DISTINCT sources — fresh keys that defeat both cache and
// singleflight — cannot open unbounded RPC round-trips).

package attest

import (
	"context"
	"crypto/sha256"
	"fmt"
	"sync"
	"time"

	"github.com/DIMO-Network/din/internal/web3"
	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
)

// erc1271CallTimeout bounds the on-chain ERC-1271 eth_call. The call runs on a
// ctx DETACHED from the requester (the singleflight fn strips cancellation so
// a flight leader's disconnect can't poison the waiters sharing its result),
// so this deadline is the only bound on the flight — without it a slow or
// unresponsive RPC_URL would pin the flight, its semaphore slot, and every
// collapsed waiter indefinitely (the HTTP WriteTimeout only sets a socket
// write deadline; it never cancels a handler ctx).
const erc1271CallTimeout = 5 * time.Second

const (
	// erc1271PositiveTTL / erc1271NegativeTTL bound how long a verification
	// result is reused without re-checking the chain. Positive results are
	// stable (a contract that accepted a signature keeps accepting it barring a
	// signer rotation) so they cache long; negative results cache SHORT so a
	// source that becomes valid — a just-deployed smart account, a rotated
	// signer — isn't locked out for ten minutes by one early rejection.
	//
	// SECURITY TRADE: the positive TTL is also the revocation window. A signer
	// rotated out of — or compromised on — an ERC-1271 contract keeps
	// validating here for up to the positive TTL after the on-chain
	// revocation, because the cached verdict is served without re-checking the
	// contract. Lower it if signer revocation must bite tighter, at the cost
	// of proportionally more eth_calls against RPC_URL.
	erc1271PositiveTTL = 10 * time.Minute
	erc1271NegativeTTL = time.Minute

	// erc1271CacheMaxEntries bounds the cache map so a spray of distinct
	// (source, hash, signature) keys can only degrade the cache toward a no-op,
	// never grow pod memory. ~10k entries of a 32-byte key + tiny value is well
	// under a megabyte.
	erc1271CacheMaxEntries = 10_000

	// defaultRPCMaxConcurrent is the eth_call concurrency cap when
	// ATTEST_RPC_MAX_CONCURRENT is unset (or nonsensical).
	defaultRPCMaxConcurrent = 16
)

// erc1271Key derives the cache/singleflight key. It deliberately includes the
// SIGNATURE, not just (source, msgHash): isValidSignature is a function of
// both, so a (source, msgHash)-only key would let a cached positive for the
// honest signature vouch for arbitrary garbage bytes over the same content —
// and let sprayed garbage negative-cache the honest signature.
func erc1271Key(signature []byte, msgHash common.Hash, source common.Address) string {
	h := sha256.New()
	h.Write(source.Bytes())
	h.Write(msgHash.Bytes())
	h.Write(signature)
	return string(h.Sum(nil))
}

// erc1271Cache is a bounded, TTL'd verification-result map. Hand-rolled rather
// than pulling an LRU dependency: at 10k entries a full O(n) eviction sweep is
// microseconds next to the eth_call it replaces, and a mutex-guarded map keeps
// the semantics obvious.
type erc1271Cache struct {
	mu      sync.Mutex
	entries map[string]erc1271CacheEntry
	// now is the cache clock, injectable so tests can age entries without
	// sleeping through real TTLs.
	now func() time.Time
}

type erc1271CacheEntry struct {
	valid   bool
	expires time.Time
}

func newERC1271Cache() *erc1271Cache {
	return &erc1271Cache{
		entries: make(map[string]erc1271CacheEntry),
		now:     time.Now,
	}
}

// get returns a live cached result; an expired entry is evicted on access so a
// stale verdict is never served.
func (c *erc1271Cache) get(key string) (valid, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return false, false
	}
	if c.now().After(e.expires) {
		delete(c.entries, key)
		return false, false
	}
	return e.valid, true
}

// put stores a result under its class TTL, evicting first when the map is at
// its bound.
func (c *erc1271Cache) put(key string, valid bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= erc1271CacheMaxEntries {
		c.evictLocked()
	}
	ttl := erc1271PositiveTTL
	if !valid {
		ttl = erc1271NegativeTTL
	}
	c.entries[key] = erc1271CacheEntry{valid: valid, expires: c.now().Add(ttl)}
}

// evictLocked frees room: expired entries first, then — when a spray of
// distinct live keys has genuinely filled the cache — arbitrary live entries
// (Go's randomized map iteration makes this an unbiased random eviction, good
// enough for a cache whose only job is absorbing retries).
func (c *erc1271Cache) evictLocked() {
	now := c.now()
	for k, e := range c.entries {
		if now.After(e.expires) {
			delete(c.entries, k)
		}
	}
	for k := range c.entries {
		if len(c.entries) < erc1271CacheMaxEntries {
			break
		}
		delete(c.entries, k)
	}
}

// verifyERC1271Signature checks signature against source's isValidSignature,
// behind the cache → singleflight → concurrency-cap ladder described in the
// package comment above.
func (v *Verifier) verifyERC1271Signature(ctx context.Context, signature []byte, msgHash common.Hash, source common.Address) (bool, error) {
	key := erc1271Key(signature, msgHash, source)
	if valid, ok := v.erc1271Cache.get(key); ok {
		return valid, nil
	}
	// Collapse concurrent identical verifications to one in-flight eth_call.
	// The flight's outcome is SHARED by every collapsed caller, so it must not
	// die with whoever happened to arrive first: singleflight runs this fn on
	// the LEADER's request ctx, and a leader whose client disconnects mid-call
	// would fan its context.Canceled out to every waiter — correlated failures
	// for requests that would have succeeded. Detach the flight from the
	// leader's lifetime (WithoutCancel keeps ctx values, drops cancellation);
	// erc1271Call re-applies erc1271CallTimeout on the detached ctx, so the
	// call — and the semaphore Acquire inside it — stays bounded without being
	// tied to any one caller.
	result, err, _ := v.erc1271Flight.Do(key, func() (any, error) {
		// Re-check under the flight: a flight that completed between our miss
		// and Do has already cached the verdict.
		if valid, ok := v.erc1271Cache.get(key); ok {
			return valid, nil
		}
		valid, err := v.erc1271Call(context.WithoutCancel(ctx), signature, msgHash, source)
		if err != nil {
			// RPC faults are NOT cached — the next attempt should retry the
			// chain, not inherit a transient outage as a verdict.
			return false, err
		}
		v.erc1271Cache.put(key, valid)
		return valid, nil
	})
	if err != nil {
		return false, err
	}
	valid, _ := result.(bool) // the flight fn only ever returns bool
	return valid, nil
}

// erc1271Call performs the actual on-chain check, gated by the concurrency cap.
func (v *Verifier) erc1271Call(ctx context.Context, signature []byte, msgHash common.Hash, source common.Address) (bool, error) {
	contract, err := web3.NewErc1271(source, v.backend)
	if err != nil {
		return false, fmt.Errorf("failed to connect to address: %s: %w", source, err)
	}

	ctx, cancel := context.WithTimeout(ctx, v.erc1271Timeout)
	defer cancel()
	// The cap is the only bound against a spray of DISTINCT sources (each a
	// fresh key that bypasses cache and singleflight). Acquire within the call
	// deadline — on the DETACHED ctx, so a queued flight that waiters share is
	// never abandoned by its leader's disconnect: still full when it fires
	// means the RPC tier is saturated or degraded, so shed the request as
	// retryable (ErrUnavailable → the handler's 503+Retry-After) instead of
	// queueing more goroutines onto it.
	if err := v.rpcSem.Acquire(ctx, 1); err != nil {
		return false, fmt.Errorf("%w: erc1271 verification capacity (%d concurrent calls) still full at deadline: %w",
			ErrUnavailable, v.rpcMaxConcurrent, err)
	}
	defer v.rpcSem.Release(1)

	result, err := contract.IsValidSignature(&bind.CallOpts{Context: ctx}, msgHash, signature)
	if err != nil {
		return false, fmt.Errorf("failed to validate signature with contract: %w", err)
	}

	return result == erc1271magicValue, nil
}
