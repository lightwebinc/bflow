package leaf

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
)

// The Merkle construction (pay-per-flow DESIGN "Usage summary & Merkle
// tree", bflow design 3.5): leaves are hashed with SHA-256 of their canonical
// bytes, sorted by SHA-256 of the leaf key, and built into a binary tree of
// pairwise SHA-256(left || right); an odd level duplicates its last node; a
// single leaf's tree root is its hash; an empty tree's root is 32 zero bytes.
//
// A duplicated-last tree lets [a, b, c] and [a, b, c, c] share a tree root,
// so the leaf count is bound into what goes on-chain (design 3.5):
//
//	direction_root = SHA-256(0x01 || leaf_count (uint32 BE) || tree_root)   37-byte input
//	usage_root     = SHA-256(0x02 || direction roots in lexicographic
//	                         direction order)                              33 or 65-byte input
//
// The prefix bytes and input lengths keep direction and usage roots apart
// from interior nodes (64-byte inputs) and from leaves (which must parse as
// their schema's canonical JSON). Owner question 2 (design section 11) asks
// whether RFC 6962 should replace this before the first on-chain anchor; the
// construction lives behind these few functions so it can.

// MaxTreeLeaves bounds one tree (a PoC bound). A summary message carries at
// most 2,048 leaves (design 3.7); a reconciled tree adds derived leaves.
const MaxTreeLeaves = 1 << 16

// maxDepth is the path length of a tree of MaxTreeLeaves leaves.
const maxDepth = 16

const (
	prefixDirection = 0x01
	prefixUsage     = 0x02
)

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
	levels    [][][32]byte // levels[0] are the leaf hashes; the last level is the root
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
	t := &Tree{direction: direction, leaves: make([]Leaf, len(items)), keyHashes: make([][32]byte, len(items))}
	level := make([][32]byte, len(items))
	for i, it := range items {
		if i > 0 && it.k == items[i-1].k {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateKey, it.l.Key())
		}
		t.leaves[i], t.keyHashes[i] = it.l, it.k
		level[i] = Hash(it.l)
	}
	t.levels = append(t.levels, level)
	for len(level) > 1 {
		next := make([][32]byte, (len(level)+1)/2)
		for i := range next {
			l := level[2*i]
			r := l
			if 2*i+1 < len(level) {
				r = level[2*i+1]
			}
			next[i] = node(l, r)
		}
		t.levels = append(t.levels, next)
		level = next
	}
	return t, nil
}

func node(l, r [32]byte) [32]byte {
	var b [64]byte
	copy(b[:32], l[:])
	copy(b[32:], r[:])
	return sha256.Sum256(b[:])
}

// Direction is the tree's direction.
func (t *Tree) Direction() string { return t.direction }

// Count is the number of leaves.
func (t *Tree) Count() int { return len(t.leaves) }

// Leaves returns the leaves in tree order (a copy of the slice).
func (t *Tree) Leaves() []Leaf { return append([]Leaf(nil), t.leaves...) }

// Leaf returns leaf i in tree order.
func (t *Tree) Leaf(i int) Leaf { return t.leaves[i] }

// Root is the tree root: 32 zero bytes for an empty tree.
func (t *Tree) Root() [32]byte {
	if len(t.leaves) == 0 {
		return [32]byte{}
	}
	return t.levels[len(t.levels)-1][0]
}

// DirectionRoot is DirectionRoot(Count, Root).
func (t *Tree) DirectionRoot() [32]byte { return DirectionRoot(uint32(len(t.leaves)), t.Root()) }

// Find returns the index of the leaf whose key is key.
func (t *Tree) Find(key []byte) (int, bool) {
	k := sha256.Sum256(key)
	i := sort.Search(len(t.keyHashes), func(i int) bool { return bytes.Compare(t.keyHashes[i][:], k[:]) >= 0 })
	if i < len(t.keyHashes) && t.keyHashes[i] == k {
		return i, true
	}
	return 0, false
}

// Path returns leaf i's sibling path, leaf level first. Where a level is odd
// and i's node is its last, the sibling is the node itself (the duplicate);
// the verifier requires exactly that.
func (t *Tree) Path(i int) ([][32]byte, error) {
	if i < 0 || i >= len(t.leaves) {
		return nil, fmt.Errorf("%w: index %d of %d", ErrTree, i, len(t.leaves))
	}
	var path [][32]byte
	for _, level := range t.levels[:len(t.levels)-1] {
		s := i ^ 1
		if s >= len(level) {
			s = i
		}
		path = append(path, level[s])
		i /= 2
	}
	return path, nil
}

// DirectionRoot binds a tree's leaf count to its root.
func DirectionRoot(count uint32, treeRoot [32]byte) [32]byte {
	var b [37]byte
	b[0] = prefixDirection
	binary.BigEndian.PutUint32(b[1:5], count)
	copy(b[5:], treeRoot[:])
	return sha256.Sum256(b[:])
}

// UsageRoot combines the direction roots of every metered direction in
// lexicographic order ("egress" before "ingress").
func UsageRoot(dirRoots map[string][32]byte) ([32]byte, error) {
	if len(dirRoots) == 0 || len(dirRoots) > 2 {
		return [32]byte{}, fmt.Errorf("%w: %d direction roots", ErrTree, len(dirRoots))
	}
	b := []byte{prefixUsage}
	for _, d := range []string{DirEgress, DirIngress} {
		if r, ok := dirRoots[d]; ok {
			b = append(b, r[:]...)
		}
	}
	if len(b) != 1+32*len(dirRoots) {
		return [32]byte{}, fmt.Errorf("%w: unknown direction in roots", ErrTree)
	}
	return sha256.Sum256(b), nil
}

// PathLen is the sibling path length a tree of count leaves gives every
// leaf: zero for one leaf, else ceil(log2(count)).
func PathLen(count uint64) int {
	n := 0
	for w := uint64(1); w < count; w <<= 1 {
		n++
	}
	return n
}

// RootFromPath recomputes a tree root from a leaf hash, its index, the leaf
// count and its sibling path. It refuses an index at or above the count, a
// path whose length does not fit the count, and a duplicated position whose
// sibling is not the node itself.
func RootFromPath(leafHash [32]byte, index, count uint64, path [][32]byte) ([32]byte, error) {
	if count == 0 || count > MaxTreeLeaves {
		return [32]byte{}, fmt.Errorf("%w: count %d", ErrProof, count)
	}
	if index >= count {
		return [32]byte{}, fmt.Errorf("%w: index %d at or above count %d", ErrProof, index, count)
	}
	if len(path) != PathLen(count) {
		return [32]byte{}, fmt.Errorf("%w: path length %d, count %d needs %d", ErrProof, len(path), count, PathLen(count))
	}
	cur, i, n := leafHash, index, count
	for _, sib := range path {
		switch {
		case i%2 == 1:
			cur = node(sib, cur)
		case i+1 == n:
			// The last node of an odd level pairs with itself.
			if sib != cur {
				return [32]byte{}, fmt.Errorf("%w: duplicated position carries a different sibling", ErrProof)
			}
			cur = node(cur, cur)
		default:
			cur = node(cur, sib)
		}
		i, n = i/2, (n+1)/2
	}
	return cur, nil
}
