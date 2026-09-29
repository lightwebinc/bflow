package leaf

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"

	"github.com/lightwebinc/bcommon/commit"
)

// The Merkle construction (pay-per-flow DESIGN "Usage summary & Merkle
// tree", bflow design 3.5, as ruled 2026-09-29, F2): leaves are sorted by
// SHA-256 of the leaf key, and each direction's leaf hashes (SHA-256 of a
// leaf's canonical bytes) are committed with the portfolio's RFC 6962
// routine, the commit package of github.com/lightwebinc/bcommon:
//
//	leaf node      = SHA-256(0x00 || leaf hash)                     33-byte input
//	interior node  = SHA-256(0x01 || left || right)                 65-byte input
//	tree root      = RFC 6962: split at the largest power of two below the
//	                 count; one leaf's root is its leaf node; an empty tree's
//	                 root is SHA-256 of the empty string
//	usage_root     = SHA-256(0x02 || tree roots in lexicographic
//	                         direction order)                       33 or 65-byte input
//
// RFC 6962 never duplicates a node and keeps leaves apart from interior
// nodes by their prefix, so [a, b, c] and [a, b, c, c] have different roots
// and the tree size is not a security binding. The leaf count the
// duplicated-last tree bound into a "direction root" existed only to close
// that tree's mutation class, so it is gone: a direction's root is its tree
// root (the summary's leaf_root), and the summary keeps leaf_count as a
// field under summary_hash. The usage root's 0x02 prefix keeps it apart from
// both node kinds.

// MaxTreeLeaves bounds one tree (a PoC bound). A summary message carries at
// most 2,048 leaves (design 3.7); a reconciled tree adds derived leaves.
const MaxTreeLeaves = 1 << 16

// maxDepth is the longest path in a tree of MaxTreeLeaves leaves.
const maxDepth = 16

const prefixUsage = 0x02

// EmptyRoot is an empty direction's tree root: RFC 6962's root of no
// leaves, SHA-256 of the empty string.
var EmptyRoot = commit.Root(nil)

// Errors a caller may test for with errors.Is.
var (
	ErrDuplicateKey = errors.New("leaf: duplicate leaf key")
	ErrTree         = errors.New("leaf: invalid tree")
	ErrProof        = errors.New("leaf: proof does not verify")
)

// Tree is one direction's tree over its period's leaves.
type Tree struct {
	direction string
	leaves    []Leaf
	keyHashes [][32]byte
	hashes    [][32]byte // leaf hashes in tree order: the RFC 6962 tree's members
	root      [32]byte
}

// Build sorts leaves by leaf-key hash and builds the tree. It refuses a leaf
// in another direction, mixed schemas, duplicate keys and more than
// MaxTreeLeaves leaves. The input slice is not modified.
func Build(direction string, leaves []Leaf) (*Tree, error) {
	if direction != DirEgress && direction != DirIngress {
		return nil, fmt.Errorf("%w: direction %q", ErrTree, direction)
	}
	if len(leaves) > MaxTreeLeaves {
		return nil, fmt.Errorf("%w: %d leaves, at most %d", ErrTree, len(leaves), MaxTreeLeaves)
	}
	type item struct {
		l Leaf
		k [32]byte
	}
	items := make([]item, len(leaves))
	for i, l := range leaves {
		if l == nil {
			return nil, fmt.Errorf("%w: nil leaf", ErrTree)
		}
		if l.Direction() != direction {
			return nil, fmt.Errorf("%w: a %s leaf in the %s tree", ErrTree, l.Direction(), direction)
		}
		if i > 0 && l.Schema() != leaves[0].Schema() {
			return nil, fmt.Errorf("%w: mixed schemas", ErrTree)
		}
		items[i] = item{l, KeyHash(l)}
	}
	sort.Slice(items, func(i, j int) bool { return bytes.Compare(items[i].k[:], items[j].k[:]) < 0 })
	t := &Tree{
		direction: direction,
		leaves:    make([]Leaf, len(items)),
		keyHashes: make([][32]byte, len(items)),
		hashes:    make([][32]byte, len(items)),
	}
	for i, it := range items {
		if i > 0 && it.k == items[i-1].k {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateKey, it.l.Key())
		}
		t.leaves[i], t.keyHashes[i], t.hashes[i] = it.l, it.k, Hash(it.l)
	}
	t.root = commit.Root(t.hashes)
	return t, nil
}

// Direction is the tree's direction.
func (t *Tree) Direction() string { return t.direction }

// Count is the number of leaves.
func (t *Tree) Count() int { return len(t.leaves) }

// Leaves returns the leaves in tree order (a copy of the slice).
func (t *Tree) Leaves() []Leaf { return append([]Leaf(nil), t.leaves...) }

// Leaf returns leaf i in tree order.
func (t *Tree) Leaf(i int) Leaf { return t.leaves[i] }

// Root is the RFC 6962 tree root: EmptyRoot for an empty tree.
func (t *Tree) Root() [32]byte { return t.root }

// Find returns the index of the leaf whose key is key.
func (t *Tree) Find(key []byte) (int, bool) {
	k := sha256.Sum256(key)
	i := sort.Search(len(t.keyHashes), func(i int) bool { return bytes.Compare(t.keyHashes[i][:], k[:]) >= 0 })
	if i < len(t.keyHashes) && t.keyHashes[i] == k {
		return i, true
	}
	return 0, false
}

// Path returns leaf i's RFC 6962 inclusion path (commit.Prove), leaf level
// first, as sibling hashes only: which side each sibling sits on follows
// from i and the leaf count (pathShape), as in RFC 6962's own verification.
func (t *Tree) Path(i int) ([][32]byte, error) {
	p, err := commit.Prove(t.hashes, i)
	if err != nil {
		return nil, fmt.Errorf("%w: index %d of %d", ErrTree, i, len(t.leaves))
	}
	path := make([][32]byte, len(p))
	for j, s := range p {
		path[j] = s.Hash
	}
	return path, nil
}

// UsageRoot combines the tree roots of every metered direction in
// lexicographic order ("egress" before "ingress").
func UsageRoot(roots map[string][32]byte) ([32]byte, error) {
	if len(roots) == 0 || len(roots) > 2 {
		return [32]byte{}, fmt.Errorf("%w: %d direction roots", ErrTree, len(roots))
	}
	b := []byte{prefixUsage}
	for _, d := range []string{DirEgress, DirIngress} {
		if r, ok := roots[d]; ok {
			b = append(b, r[:]...)
		}
	}
	if len(b) != 1+32*len(roots) {
		return [32]byte{}, fmt.Errorf("%w: unknown direction in roots", ErrTree)
	}
	return sha256.Sum256(b), nil
}

// pathShape is the side of each sibling on the inclusion path of leaf index
// in an RFC 6962 tree of count leaves, leaf level first: true where the
// sibling sits to the left (commit.Step.Left). Its length is the path
// length. The caller checks index < count.
func pathShape(index, count uint64) []bool {
	var top []bool // root level first
	for count > 1 {
		k := uint64(1)
		for k*2 < count {
			k *= 2
		}
		if index < k {
			top = append(top, false)
			count = k
		} else {
			top = append(top, true)
			index, count = index-k, count-k
		}
	}
	shape := make([]bool, len(top))
	for i, left := range top {
		shape[len(top)-1-i] = left
	}
	return shape
}

// RootFromPath recomputes a tree root from a leaf hash, its index, the leaf
// count and its sibling path, with commit's leaf and node hashes. It
// refuses an index at or above the count and a path whose length is not the
// one RFC 6962 gives that index in a tree of that count. The index and count
// shape the path; they are not bound into the root, so a proof proves that
// its leaf is in the tree, not where.
func RootFromPath(leafHash [32]byte, index, count uint64, path [][32]byte) ([32]byte, error) {
	if count == 0 || count > MaxTreeLeaves {
		return [32]byte{}, fmt.Errorf("%w: count %d", ErrProof, count)
	}
	if index >= count {
		return [32]byte{}, fmt.Errorf("%w: index %d at or above count %d", ErrProof, index, count)
	}
	shape := pathShape(index, count)
	if len(path) != len(shape) {
		return [32]byte{}, fmt.Errorf("%w: path length %d, index %d of %d needs %d", ErrProof, len(path), index, count, len(shape))
	}
	cur := commit.LeafHash(leafHash)
	for i, sib := range path {
		if shape[i] {
			cur = commit.NodeHash(sib, cur)
		} else {
			cur = commit.NodeHash(cur, sib)
		}
	}
	return cur, nil
}
