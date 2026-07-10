package attest

import (
	"context"
	"math/big"
	"sync"
	"testing"
	"time"

	ethereum "github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi/bind"
	"github.com/ethereum/go-ethereum/common"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// fakeBackend is a minimal bind.ContractBackend for the ERC-1271 view call,
// which only touches CallContract (and CodeAt when the output is empty). The
// embedded interface leaves every other method nil — calling one panics, which
// is exactly what a test wants from an unexpected code path.
type fakeBackend struct {
	bind.ContractBackend
	mu      sync.Mutex
	calls   int
	result  []byte        // abi-encoded bytes4 return
	entered chan struct{} // when non-nil, receives one send per CallContract entry
	block   chan struct{} // when non-nil, CallContract blocks until closed (or ctx done)
}

func (f *fakeBackend) CallContract(ctx context.Context, _ ethereum.CallMsg, _ *big.Int) ([]byte, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.entered != nil {
		f.entered <- struct{}{}
	}
	if f.block != nil {
		select {
		case <-f.block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return f.result, nil
}

func (f *fakeBackend) CodeAt(context.Context, common.Address, *big.Int) ([]byte, error) {
	return []byte{0x01}, nil // "a contract lives here" — keeps bind from ErrNoCode
}

func (f *fakeBackend) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// magicResult is the abi-encoded isValidSignature success return: the bytes4
// magic value 0x1626ba7e right-padded to one 32-byte word.
func magicResult() []byte {
	return common.RightPadBytes([]byte{0x16, 0x26, 0xba, 0x7e}, 32)
}

// rejectResult is a zero bytes4 — a contract refusing the signature.
func rejectResult() []byte {
	return make([]byte, 32)
}

// A second identical verification must be served from the cache — one caller
// re-posting (or a device retrying) the same attestation must not re-open an
// eth_call against the single RPC_URL (scale review #3).
func TestVerifyERC1271_SecondIdenticalCallHitsCache(t *testing.T) {
	t.Parallel()
	backend := &fakeBackend{result: magicResult()}
	v := NewVerifierWithBackend(backend, 0, zerolog.Nop())

	sig := []byte("sig-bytes")
	hash := common.HexToHash("0x01")
	source := common.HexToAddress("0xAA")

	for range 2 {
		ok, err := v.verifyERC1271Signature(context.Background(), sig, hash, source)
		require.NoError(t, err)
		assert.True(t, ok)
	}
	assert.Equal(t, 1, backend.callCount(), "the second identical verification must hit the cache, not the backend")
}

// A negative result is cached too (a spray of the same garbage signature must
// not re-call the chain) but with a SHORTER TTL, so a wallet that becomes valid
// isn't locked out by one early rejection.
func TestVerifyERC1271_NegativeResultCachedWithShorterTTL(t *testing.T) {
	t.Parallel()
	backend := &fakeBackend{result: rejectResult()}
	v := NewVerifierWithBackend(backend, 0, zerolog.Nop())

	sig := []byte("garbage")
	hash := common.HexToHash("0x02")
	source := common.HexToAddress("0xBB")

	for range 2 {
		ok, err := v.verifyERC1271Signature(context.Background(), sig, hash, source)
		require.NoError(t, err)
		assert.False(t, ok)
	}
	assert.Equal(t, 1, backend.callCount(), "the rejection must be served from the negative cache")

	// Advance the cache clock past the negative TTL (but well under the positive
	// TTL): the negative entry must expire and the next attempt re-check the chain.
	v.erc1271Cache.now = func() time.Time { return time.Now().Add(erc1271NegativeTTL + time.Second) }
	ok, err := v.verifyERC1271Signature(context.Background(), sig, hash, source)
	require.NoError(t, err)
	assert.False(t, ok)
	assert.Equal(t, 2, backend.callCount(), "an expired negative entry must re-verify against the backend")
}

// A positive entry must outlive the negative TTL — the two classes age on
// different clocks.
func TestVerifyERC1271_PositiveTTLOutlivesNegativeTTL(t *testing.T) {
	t.Parallel()
	backend := &fakeBackend{result: magicResult()}
	v := NewVerifierWithBackend(backend, 0, zerolog.Nop())

	sig := []byte("sig")
	hash := common.HexToHash("0x03")
	source := common.HexToAddress("0xCC")

	_, err := v.verifyERC1271Signature(context.Background(), sig, hash, source)
	require.NoError(t, err)

	// Past the negative TTL but inside the positive TTL: still a cache hit.
	v.erc1271Cache.now = func() time.Time { return time.Now().Add(erc1271NegativeTTL + time.Second) }
	ok, err := v.verifyERC1271Signature(context.Background(), sig, hash, source)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, 1, backend.callCount(), "a positive entry must survive past the negative TTL")

	// Past the positive TTL: expired, re-verify.
	v.erc1271Cache.now = func() time.Time { return time.Now().Add(erc1271PositiveTTL + time.Second) }
	_, err = v.verifyERC1271Signature(context.Background(), sig, hash, source)
	require.NoError(t, err)
	assert.Equal(t, 2, backend.callCount(), "an expired positive entry must re-verify against the backend")
}

// Concurrent identical verifications must collapse to ONE in-flight eth_call
// (singleflight): a device retry burst or duplicated delivery must not
// multiply load on the RPC endpoint.
func TestVerifyERC1271_ConcurrentIdenticalCallsCollapse(t *testing.T) {
	t.Parallel()
	backend := &fakeBackend{
		result:  magicResult(),
		entered: make(chan struct{}, 1),
		block:   make(chan struct{}),
	}
	v := NewVerifierWithBackend(backend, 0, zerolog.Nop())

	sig := []byte("sig")
	hash := common.HexToHash("0x04")
	source := common.HexToAddress("0xDD")

	var g errgroup.Group
	for range 8 {
		g.Go(func() error {
			ok, err := v.verifyERC1271Signature(context.Background(), sig, hash, source)
			if err == nil && !ok {
				return assert.AnError
			}
			return err
		})
	}
	<-backend.entered // the flight leader is inside the backend call…
	close(backend.block)
	require.NoError(t, g.Wait())
	assert.Equal(t, 1, backend.callCount(), "concurrent identical verifications must collapse to one eth_call")
}

// The concurrency cap bounds eth_calls across DISTINCT keys — the spray-of-
// sources case that cache and singleflight cannot help with. A caller that
// cannot acquire a slot before its deadline must get a RETRYABLE error
// (ErrUnavailable → 503), never an unbounded queue onto a degraded RPC.
func TestVerifyERC1271_ConcurrencyCapMapsToRetryableUnavailable(t *testing.T) {
	t.Parallel()
	backend := &fakeBackend{
		result:  magicResult(),
		entered: make(chan struct{}, 1),
		block:   make(chan struct{}),
	}
	v := NewVerifierWithBackend(backend, 1, zerolog.Nop()) // cap = 1 slot

	holdDone := make(chan error, 1)
	go func() {
		_, err := v.verifyERC1271Signature(context.Background(), []byte("sig"), common.HexToHash("0x05"), common.HexToAddress("0xEE"))
		holdDone <- err
	}()
	<-backend.entered // the slot is held inside the backend call

	// A different source (distinct key — no cache, no singleflight) with a short
	// deadline: the full semaphore must shed it as retryable, not queue forever.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := v.verifyERC1271Signature(ctx, []byte("sig"), common.HexToHash("0x06"), common.HexToAddress("0xFF"))
	require.ErrorIs(t, err, ErrUnavailable, "a full concurrency cap at deadline must map to the retryable 503 class")

	close(backend.block)
	require.NoError(t, <-holdDone)
	assert.Equal(t, 1, backend.callCount(), "the shed request must never have reached the backend")
}

// The cache is bounded: filling it past the max must never grow the map beyond
// the cap (an attacker spraying distinct sources can only degrade the cache
// toward a no-op, never grow pod memory).
func TestERC1271Cache_SizeBounded(t *testing.T) {
	t.Parallel()
	c := newERC1271Cache()
	for i := range erc1271CacheMaxEntries + 100 {
		c.put(string(rune(i))+"-key", true)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	assert.LessOrEqual(t, len(c.entries), erc1271CacheMaxEntries, "cache must never exceed its bound")
}

// Expired entries are evicted on access — a stale hit must never be served.
func TestERC1271Cache_ExpiredEntryEvictedOnGet(t *testing.T) {
	t.Parallel()
	c := newERC1271Cache()
	c.put("k", true)
	c.now = func() time.Time { return time.Now().Add(erc1271PositiveTTL + time.Second) }
	_, ok := c.get("k")
	assert.False(t, ok, "an expired entry must miss")
	c.mu.Lock()
	defer c.mu.Unlock()
	assert.Empty(t, c.entries, "the expired entry must be evicted on access")
}
