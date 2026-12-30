package realchain

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bcommon/headers"

	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
)

// testBits is a test chain's target (the easiest there is).
const testBits = 0x207fffff

// headerChain is a chaintracks v2 service over headers the test mines at a
// test chain's target: real fields, real hashes, real work.
type headerChain struct {
	mu   sync.Mutex
	at   map[uint32]string // height: the header as JSON
	hash map[uint32]chainhash.Hash
	root map[uint32]chainhash.Hash
	tip  uint32
}

// mine adds the header at height on top of prev.
func (c *headerChain) mine(height uint32, prev chainhash.Hash) chainhash.Hash {
	root := chainhash.DoubleHashH([]byte(fmt.Sprintf("root %d %s", height, prev)))
	var raw [80]byte
	binary.LittleEndian.PutUint32(raw[0:], 0x20000000)
	copy(raw[4:], prev[:])
	copy(raw[36:], root[:])
	binary.LittleEndian.PutUint32(raw[68:], 1_794_000_000+height)
	binary.LittleEndian.PutUint32(raw[72:], testBits)
	var hash chainhash.Hash
	var nonce uint32
	for ; ; nonce++ {
		binary.LittleEndian.PutUint32(raw[76:], nonce)
		hash = chainhash.DoubleHashH(raw[:])
		if hash[31] < 0x7f { // below the target 0x7fffff << 232
			break
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at[height] = fmt.Sprintf(`{"bits":%d,"hash":%q,"height":%d,"merkleRoot":%q,"nonce":%d,"previousHash":%q,"time":%d,"version":%d}`,
		testBits, hash.String(), height, root.String(), nonce, prev.String(), 1_794_000_000+height, 0x20000000)
	c.hash[height], c.root[height] = hash, root
	if height > c.tip {
		c.tip = height
	}
	return hash
}

func (c *headerChain) rootAt(h uint32) chainhash.Hash {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.root[h]
}

// newHeaderChain serves heights 1..n, each on top of the one below.
func newHeaderChain(t *testing.T, n uint32) (*headerChain, string) {
	t.Helper()
	c := &headerChain{at: map[uint32]string{}, hash: map[uint32]chainhash.Hash{}, root: map[uint32]chainhash.Hash{}}
	prev := chainhash.Hash{9}
	for h := uint32(1); h <= n; h++ {
		prev = c.mine(h, prev)
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if r.URL.Path == "/height" {
			_, _ = fmt.Fprintf(w, `{"height":%d}`, c.tip)
			return
		}
		var h uint32
		if _, err := fmt.Sscanf(r.URL.Path, "/header/height/%d", &h); err != nil || c.at[h] == "" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(c.at[h]))
	}))
	t.Cleanup(ts.Close)
	return c, "chaintracks:" + ts.URL
}

// TestProveDepth: a source that serves header fields has to show every
// block it counts on top of a transaction's block, each with its work and
// each on top of the one below. Its tip alone is not taken.
func TestProveDepth(t *testing.T) {
	ctx := context.Background()
	hc, spec := newHeaderChain(t, 6)
	hs, err := OpenHeaders(ctx, spec, true)
	if err != nil {
		t.Fatal(err)
	}
	var _ settle.DepthProver = hs
	var _ settle.DepthProver = (*Chain)(nil)
	if err := hs.ProveDepth(ctx, 4, 3, hc.rootAt(4)); err != nil {
		t.Fatalf("three linked blocks from 4: %v", err)
	}
	if err := hs.ProveDepth(ctx, 1, 6, hc.rootAt(1)); err != nil {
		t.Fatalf("the whole chain: %v", err)
	}
	// A block it counts and cannot show: not yet, and not final.
	err = hs.ProveDepth(ctx, 5, 3, hc.rootAt(5))
	if !errors.Is(err, headers.ErrUnknownHeight) || errors.Is(err, settle.ErrDepthRefuted) {
		t.Fatalf("a header it does not hold: %v", err)
	}
	// The source says its tip is 9 and has nothing to show for it: a tip is
	// a word, the headers are the proof.
	hc.mu.Lock()
	hc.tip = 9
	hc.mu.Unlock()
	if tip, err := hs.CurrentHeight(ctx); err != nil || tip != 9 {
		t.Fatalf("tip: %d %v", tip, err)
	}
	if err := hs.ProveDepth(ctx, 6, 4, hc.rootAt(6)); !errors.Is(err, headers.ErrUnknownHeight) {
		t.Fatalf("depth by a tip with no headers: %v", err)
	}
	// The header at the proof's height commits to another root than the
	// proof's: nothing is counted on it, whatever root the client kept, and
	// it is not final (the next check of the proof decides).
	err = hs.ProveDepth(ctx, 4, 3, chainhash.Hash{0xaa})
	if !errors.Is(err, ErrBaseChanged) || errors.Is(err, settle.ErrDepthRefuted) {
		t.Fatalf("a base header with another root: %v", err)
	}
	if err := hs.ProveDepth(ctx, 4, 1, hc.rootAt(5)); !errors.Is(err, ErrBaseChanged) {
		t.Fatalf("the root of the block above: %v", err)
	}
	// Through the chain, as the SPV wrapper asks.
	c := &Chain{Headers: hs}
	if err := c.ProveDepth(ctx, 4, 3, hc.rootAt(4)); err != nil {
		t.Fatalf("through the chain: %v", err)
	}
	if err := c.ProveDepth(ctx, 5, 3, hc.rootAt(5)); !errors.Is(err, headers.ErrUnknownHeight) {
		t.Fatalf("through the chain, missing: %v", err)
	}
	// A header source that cannot prove depth is taken at its tip.
	n := newNetwork(t, 31)
	if err := chainOver(n, &lagging{t: n.c.Tracker()}).ProveDepth(ctx, 1, 5, chainhash.Hash{}); err != nil {
		t.Fatalf("no prover: %v", err)
	}
	var nilChain *Chain
	if err := nilChain.ProveDepth(ctx, 1, 1, chainhash.Hash{}); !errors.Is(err, ErrConfig) {
		t.Fatalf("nil chain: %v", err)
	}
	var nilHeaders *Headers
	if err := nilHeaders.ProveDepth(ctx, 1, 1, chainhash.Hash{}); !errors.Is(err, ErrConfig) {
		t.Fatalf("nil headers: %v", err)
	}

	// A header with real work that is not on top of the one below: final.
	broken, bspec := newHeaderChain(t, 4)
	broken.mine(5, chainhash.Hash{7}) // a parent that is not block 4
	bs, err := OpenHeaders(ctx, bspec, true)
	if err != nil {
		t.Fatal(err)
	}
	err = bs.ProveDepth(ctx, 4, 2, broken.rootAt(4))
	if !errors.Is(err, ErrChainBroken) || !errors.Is(err, settle.ErrDepthRefuted) || !strings.Contains(err.Error(), "header 5") {
		t.Fatalf("a header that does not link: %v", err)
	}
	if err := bs.ProveDepth(ctx, 3, 2, broken.rootAt(3)); err != nil {
		t.Fatalf("the linked part: %v", err)
	}
	// A header whose fields do not hash to its hash: an error, never a pass.
	broken.mu.Lock()
	broken.at[4] = strings.Replace(broken.at[4], `"version":536870912`, `"version":536870913`, 1)
	broken.mu.Unlock()
	if err := bs.ProveDepth(ctx, 3, 2, broken.rootAt(3)); err == nil {
		t.Fatal("a forged header was counted")
	}

	// This host's own header daemon serves no header fields: trusted.
	nat, err := OpenHeaders(ctx, nativeHeaders(t, 900), false)
	if err != nil {
		t.Fatal(err)
	}
	if err := nat.ProveDepth(ctx, 890, 6, chainhash.Hash{}); err != nil {
		t.Fatalf("native: %v", err)
	}
}

// TestHeaderTime: a source that serves header fields gives the time a
// header carries, read and held to its work; through the chain too. A
// native source, or a chain whose header source gives none, answers
// station.ErrNoHeaderTime.
func TestHeaderTime(t *testing.T) {
	ctx := context.Background()
	_, spec := newHeaderChain(t, 6)
	hs, err := OpenHeaders(ctx, spec, true)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Unix(1_794_000_000+5, 0).UTC()
	if got, err := hs.HeaderTime(ctx, 5); err != nil || !got.Equal(want) {
		t.Fatalf("header 5: %s %v, want %s", got, err, want)
	}
	if got, err := (&Chain{Headers: hs}).HeaderTime(ctx, 5); err != nil || !got.Equal(want) {
		t.Fatalf("through the chain: %s %v", got, err)
	}
	if _, err := hs.HeaderTime(ctx, 9); err == nil || errors.Is(err, station.ErrNoHeaderTime) {
		t.Fatalf("a header it does not hold: %v", err)
	}
	native := &Headers{Client: &headers.Client{Kind: headers.Native}}
	if _, err := native.HeaderTime(ctx, 5); !errors.Is(err, station.ErrNoHeaderTime) {
		t.Fatalf("native source: %v", err)
	}
	n := newNetwork(t, 31)
	if _, err := chainOver(n, &lagging{t: n.c.Tracker()}).HeaderTime(ctx, 1); !errors.Is(err, station.ErrNoHeaderTime) {
		t.Fatalf("a header source with no times: %v", err)
	}
}
