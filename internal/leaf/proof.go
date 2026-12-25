package leaf

import (
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/lightwebinc/bflow/core/canon"
)

// Proof is a single-leaf disclosure proof (design 3.5): the leaf bytes, its
// index and its direction's leaf count (which shape the RFC 6962 path), its
// sibling path, and the other metered directions' tree roots. It verifies
// against the on-chain usage_root alone (the MCH payload of a mined
// settlement) and reveals neither the summary, nor any aggregate, nor any
// other leaf.
type Proof struct {
	Count     uint64            `json:"count"`
	Direction string            `json:"direction"`
	Index     uint64            `json:"index"`
	Leaf      json.RawMessage   `json:"leaf"`
	Others    map[string]string `json:"others"`
	Path      []string          `json:"path"`
}

// MaxProofBytes bounds a proof document: a leaf, a path of at most 16
// hashes, and one other direction's tree root.
const MaxProofBytes = MaxLeafBytes + 4096

// ProofLimits bounds a proof document before and while it is parsed.
var ProofLimits = canon.Limits{MaxBytes: MaxProofBytes, MaxDepth: 3, MaxMembers: 64}

// Prove builds leaf i's proof. others are the tree roots of every other
// metered direction (the summary's leaf_root of each).
func (t *Tree) Prove(i int, others map[string][32]byte) (*Proof, error) {
	path, err := t.Path(i)
	if err != nil {
		return nil, err
	}
	p := &Proof{
		Count:     uint64(len(t.leaves)),
		Direction: t.direction,
		Index:     uint64(i),
		Leaf:      t.leaves[i].Encode(),
		Others:    map[string]string{},
		Path:      make([]string, len(path)),
	}
	for d, r := range others {
		if d == t.direction {
			return nil, fmt.Errorf("%w: others carries the proof's own direction", ErrTree)
		}
		p.Others[d] = hex.EncodeToString(r[:])
	}
	for j, h := range path {
		p.Path[j] = hex.EncodeToString(h[:])
	}
	return p, nil
}

// Encode is the proof's canonical bytes.
func (p *Proof) Encode() ([]byte, error) { return canon.Marshal(p) }

// DecodeProof parses a canonical proof, checking the byte bound first and
// the path and others bounds before decoding their hashes.
func DecodeProof(data []byte) (*Proof, error) {
	if len(data) > MaxProofBytes {
		return nil, fmt.Errorf("%w: proof of %d bytes", canon.ErrTooLarge, len(data))
	}
	var p Proof
	if err := canon.Unmarshal(data, ProofLimits, &p); err != nil {
		return nil, err
	}
	if p.Others == nil || p.Path == nil {
		return nil, fmt.Errorf("%w: others and path must be present", ErrProof)
	}
	return &p, nil
}

// Verify checks the proof against a usage root and the pinned schema, and
// returns the proved leaf. It refuses a leaf that does not parse as the
// schema's canonical JSON (so an interior node offered as a leaf is refused),
// a leaf in another direction, an index at or above the count, a path whose
// length is not RFC 6962's for that index and count, and any root mismatch.
func (p *Proof) Verify(usageRoot [32]byte, schema string) (Leaf, error) {
	if p.Direction != DirEgress && p.Direction != DirIngress {
		return nil, fmt.Errorf("%w: direction %q", ErrProof, p.Direction)
	}
	if len(p.Path) > maxDepth || len(p.Others) > 1 {
		return nil, fmt.Errorf("%w: path of %d, %d other roots", ErrProof, len(p.Path), len(p.Others))
	}
	l, err := Decode(p.Leaf, schema)
	if err != nil {
		return nil, fmt.Errorf("%w: leaf: %v", ErrProof, err)
	}
	if l.Direction() != p.Direction {
		return nil, fmt.Errorf("%w: a %s leaf proved in %s", ErrProof, l.Direction(), p.Direction)
	}
	path := make([][32]byte, len(p.Path))
	for i, s := range p.Path {
		b, err := canon.DecodeHex(s, 32)
		if err != nil {
			return nil, fmt.Errorf("%w: path[%d]: %v", ErrProof, i, err)
		}
		copy(path[i][:], b)
	}
	tree, err := RootFromPath(Hash(l), p.Index, p.Count, path)
	if err != nil {
		return nil, err
	}
	roots := map[string][32]byte{p.Direction: tree}
	for d, s := range p.Others {
		if d == p.Direction || (d != DirEgress && d != DirIngress) {
			return nil, fmt.Errorf("%w: other direction %q", ErrProof, d)
		}
		b, err := canon.DecodeHex(s, 32)
		if err != nil {
			return nil, fmt.Errorf("%w: others[%s]: %v", ErrProof, d, err)
		}
		var r [32]byte
		copy(r[:], b)
		roots[d] = r
	}
	got, err := UsageRoot(roots)
	if err != nil {
		return nil, err
	}
	if got != usageRoot {
		return nil, fmt.Errorf("%w: usage root mismatch", ErrProof)
	}
	return l, nil
}
