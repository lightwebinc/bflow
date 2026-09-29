package leaf

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/lightwebinc/bcommon/commit"
)

func egressLeaves(n int) []Leaf {
	out := make([]Leaf, n)
	for i := range out {
		out[i] = usage(fmt.Sprintf("cu_%04d", i), "edge-a", ClassAll, DirEgress, uint64(1000+i))
	}
	return out
}

func usageRootOf(t *testing.T, trees ...*Tree) [32]byte {
	t.Helper()
	m := map[string][32]byte{}
	for _, tr := range trees {
		m[tr.Direction()] = tr.Root()
	}
	r, err := UsageRoot(m)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestTreeShapes(t *testing.T) {
	empty, err := Build(DirEgress, nil)
	if err != nil {
		t.Fatal(err)
	}
	if empty.Root() != sha256.Sum256(nil) || EmptyRoot != sha256.Sum256(nil) || empty.Count() != 0 {
		t.Fatal("empty tree root is not SHA-256 of the empty string")
	}
	one, _ := Build(DirEgress, egressLeaves(1))
	h1 := Hash(one.Leaf(0))
	if one.Root() != sha256.Sum256(append([]byte{0x00}, h1[:]...)) {
		t.Fatal("a single leaf's root is not its RFC 6962 leaf node")
	}
	three, _ := Build(DirEgress, egressLeaves(3))
	var l [3][32]byte
	for i := range l {
		h := Hash(three.Leaf(i))
		l[i] = sha256.Sum256(append([]byte{0x00}, h[:]...))
	}
	nodeOf := func(a, b [32]byte) [32]byte { return sha256.Sum256(append(append([]byte{0x01}, a[:]...), b[:]...)) }
	if three.Root() != nodeOf(nodeOf(l[0], l[1]), l[2]) {
		t.Fatal("three leaves do not split 2 + 1 under RFC 6962")
	}
	if three.Root() == nodeOf(nodeOf(l[0], l[1]), nodeOf(l[2], l[2])) {
		t.Fatal("odd level duplicated its last node")
	}
	// Sorted by leaf-key hash.
	for i := 1; i < three.Count(); i++ {
		a, b := KeyHash(three.Leaf(i-1)), KeyHash(three.Leaf(i))
		if bytes.Compare(a[:], b[:]) >= 0 {
			t.Fatal("leaves not sorted by key hash")
		}
	}
	if _, err := Build(DirIngress, egressLeaves(1)); !errors.Is(err, ErrTree) {
		t.Fatal("an egress leaf entered the ingress tree")
	}
	if _, err := Build(DirEgress, []Leaf{egressLeaves(1)[0], flow("l", 0)}); !errors.Is(err, ErrTree) {
		t.Fatal("mixed schemas accepted")
	}
}

// TestPathShapeIsCommits: the side of every sibling, derived from the index
// and the count, is the side bcommon's commit.Prove reports, and the path
// verifies with commit.Verify, for every leaf of every tree up to 70 leaves.
func TestPathShapeIsCommits(t *testing.T) {
	for n := 1; n <= 70; n++ {
		tr, err := Build(DirEgress, egressLeaves(n))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			want, err := commit.Prove(tr.hashes, i)
			if err != nil {
				t.Fatal(err)
			}
			shape := pathShape(uint64(i), uint64(n))
			if len(shape) != len(want) {
				t.Fatalf("n=%d i=%d: shape of %d, commit path of %d", n, i, len(shape), len(want))
			}
			for j := range want {
				if shape[j] != want[j].Left {
					t.Fatalf("n=%d i=%d step %d: side differs from commit.Prove", n, i, j)
				}
			}
			if !commit.Verify(tr.hashes[i], want, tr.Root()) {
				t.Fatalf("n=%d i=%d: commit.Verify refused the tree's own path", n, i)
			}
			path, _ := tr.Path(i)
			got, err := RootFromPath(tr.hashes[i], uint64(i), uint64(n), path)
			if err != nil || got != tr.Root() {
				t.Fatalf("n=%d i=%d: RootFromPath: %v", n, i, err)
			}
		}
	}
}

func TestProofsEveryShape(t *testing.T) {
	in, _ := Build(DirIngress, []Leaf{usage("cu_x", "edge-a", ClassAll, DirIngress, 5)})
	for n := 1; n <= 33; n++ {
		tr, err := Build(DirEgress, egressLeaves(n))
		if err != nil {
			t.Fatal(err)
		}
		root := usageRootOf(t, tr, in)
		for i := 0; i < n; i++ {
			p, err := tr.Prove(i, map[string][32]byte{DirIngress: in.Root()})
			if err != nil {
				t.Fatal(err)
			}
			b, err := p.Encode()
			if err != nil {
				t.Fatal(err)
			}
			q, err := DecodeProof(b)
			if err != nil {
				t.Fatal(err)
			}
			l, err := q.Verify(root, SchemaUsageV1)
			if err != nil {
				t.Fatalf("n=%d i=%d: %v", n, i, err)
			}
			if !bytes.Equal(l.Encode(), tr.Leaf(i).Encode()) {
				t.Fatal("verified a different leaf")
			}
		}
	}
}

// TestNoDuplicatedLastMutation: under the duplicated-last tree this
// replaced, [a, b, c] and [a, b, c, c] shared a tree root, which is why the
// leaf count was bound in. RFC 6962 never duplicates, so the two trees have
// different roots, and a proof claiming a fourth leaf is refused with no
// count binding at all.
func TestNoDuplicatedLastMutation(t *testing.T) {
	tr, _ := Build(DirEgress, egressLeaves(3))
	root := usageRootOf(t, tr)
	h := tr.hashes
	if commit.Root([][32]byte{h[0], h[1], h[2]}) == commit.Root([][32]byte{h[0], h[1], h[2], h[2]}) {
		t.Fatal("[a, b, c] and [a, b, c, c] share an RFC 6962 root")
	}
	good, _ := tr.Prove(2, nil)
	if _, err := good.Verify(root, SchemaUsageV1); err != nil {
		t.Fatal(err)
	}
	// Index 3 of 4: sibling c itself, then the left subtree.
	lc := commit.LeafHash(h[2])
	forged := [][32]byte{h[2], commit.NodeHash(commit.LeafHash(h[0]), commit.LeafHash(h[1]))}
	p := *good
	p.Index, p.Count = 3, 4
	p.Path = []string{fmt.Sprintf("%x", forged[0]), fmt.Sprintf("%x", forged[1])}
	if _, err := p.Verify(root, SchemaUsageV1); !errors.Is(err, ErrProof) {
		t.Fatalf("duplicated-last mutation accepted: %v", err)
	}
	p.Path[0] = fmt.Sprintf("%x", lc)
	if _, err := p.Verify(root, SchemaUsageV1); !errors.Is(err, ErrProof) {
		t.Fatalf("duplicated-last mutation (leaf node sibling) accepted: %v", err)
	}
}

// TestProofProvesMembership: the index and count shape the path and are not
// bound into the root (RFC 6962; the summary's leaf_count, under
// summary_hash, is what commits to the count). A proof relabelled with
// another index and count that give the same path shape still proves only
// what it proved, that the same leaf is in the tree; any relabelling that
// changes the shape is refused.
func TestProofProvesMembership(t *testing.T) {
	tr, _ := Build(DirEgress, egressLeaves(5))
	root := usageRootOf(t, tr)
	base, _ := tr.Prove(1, nil)
	same := *base
	same.Count = 6 // index 1 of 6 has index 1 of 5's shape
	l, err := same.Verify(root, SchemaUsageV1)
	if err != nil || !bytes.Equal(l.Encode(), tr.Leaf(1).Encode()) {
		t.Fatalf("a same-shape relabel did not prove the same leaf: %v", err)
	}
	for _, c := range []uint64{2, 3, 4, 9} {
		p := *base
		p.Count = c
		if _, err := p.Verify(root, SchemaUsageV1); !errors.Is(err, ErrProof) {
			t.Errorf("count %d: accepted", c)
		}
	}
}

func TestProofRefusals(t *testing.T) {
	tr, _ := Build(DirEgress, egressLeaves(5))
	root := usageRootOf(t, tr)
	base, _ := tr.Prove(1, nil) // path of 3: leaf 0, node (2, 3), leaf 4
	mut := func(f func(p *Proof)) error {
		p := *base
		p.Path = append([]string(nil), base.Path...)
		p.Others = map[string]string{}
		f(&p)
		_, err := p.Verify(root, SchemaUsageV1)
		return err
	}
	cases := map[string]func(p *Proof){
		"wrong count":         func(p *Proof) { p.Count = 3 },
		"wrong index":         func(p *Proof) { p.Index = 0 },
		"index at count":      func(p *Proof) { p.Index = 5 },
		"path too long":       func(p *Proof) { p.Path = append(p.Path, p.Path[0]) },
		"path too short":      func(p *Proof) { p.Path = p.Path[:2] },
		"wrong sibling":       func(p *Proof) { p.Path[0] = p.Path[1] },
		"siblings swapped":    func(p *Proof) { p.Path[1], p.Path[2] = p.Path[2], p.Path[1] },
		"wrong direction":     func(p *Proof) { p.Direction = DirIngress },
		"extra other root":    func(p *Proof) { p.Others[DirIngress] = p.Path[0] },
		"own direction other": func(p *Proof) { p.Others[DirEgress] = p.Path[0] },
		"interior node leaf": func(p *Proof) {
			h := sha256.Sum256(nil)
			p.Leaf = append([]byte(`"`), append([]byte(fmt.Sprintf("%x", h)), '"')...)
		},
		"another leaf": func(p *Proof) { p.Leaf = tr.Leaf(0).Encode() },
	}
	for name, f := range cases {
		if err := mut(f); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := base.Verify(root, SchemaFlow5V1); err == nil {
		t.Error("a usage-v1 leaf verified under a pinned flow5-v1 schema")
	}
	if _, err := DecodeProof(bytes.Repeat([]byte("a"), MaxProofBytes+1)); err == nil {
		t.Error("oversized proof accepted")
	}
}

func TestUsageRootOrder(t *testing.T) {
	a, b := [32]byte{1}, [32]byte{2}
	r1, _ := UsageRoot(map[string][32]byte{DirEgress: a, DirIngress: b})
	r2, _ := UsageRoot(map[string][32]byte{DirEgress: b, DirIngress: a})
	if r1 == r2 {
		t.Fatal("direction order does not matter")
	}
	want := sha256.Sum256(append(append([]byte{prefixUsage}, a[:]...), b[:]...))
	if r1 != want {
		t.Fatal("usage root is not SHA-256(0x02 || egress || ingress)")
	}
	if _, err := UsageRoot(map[string][32]byte{"sideways": a}); err == nil {
		t.Fatal("unknown direction accepted")
	}
}

// TestProofGolden pins a disclosure proof (design section 9 F1.2 goldens).
func TestProofGolden(t *testing.T) {
	tr, _ := Build(DirEgress, egressLeaves(5))
	in, _ := Build(DirIngress, nil)
	p, _ := tr.Prove(3, map[string][32]byte{DirIngress: in.Root()})
	b, _ := p.Encode()
	root := usageRootOf(t, tr, in)
	doc := append([]byte(fmt.Sprintf(`{"proof":%s,"usage_root":"%x"}`, b, root)), '\n')
	path := filepath.Join("testdata", "proof.json")
	if *update {
		if err := os.WriteFile(path, doc, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(doc, want) {
		t.Fatalf("proof golden differs:\n got %s\nwant %s", doc, want)
	}
}
