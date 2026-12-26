package station

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
)

// TestTokensNetAndPrepay: after periods where P1 pays X net and the
// customer pays X on its prepay channel, Tokens reads from X's state files
// every token paid to X, each of which X's key spends (AddTokenInput
// checks the lock against the key id named), and none paid by X.
func TestTokensNetAndPrepay(t *testing.T) {
	t.Parallel()
	s := newStar(t, nil)
	for range 3 {
		s.next(map[string]uint64{"link-p1-x": 900_000, "link-x-p1": 100_000}, 1_000_000)
	}
	for i := 0; i < 20; i++ {
		s.mine(1)
	}
	check := func(path string, wantKind string) int {
		t.Helper()
		refs, err := Tokens(path)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, r := range refs {
			if r.Kind != wantKind && (wantKind != "settlement" || r.Kind != "close") {
				t.Fatalf("%s: kind %s", path, r.Kind)
			}
			id, _ := chainhash.NewHashFromHex(r.Txid)
			src, err := s.chain.Transaction(*id)
			if err != nil {
				t.Fatalf("%s: %v", r.Txid, err)
			}
			payer, err := keys.ParsePubKeyHex(r.Payer)
			if err != nil {
				t.Fatal(err)
			}
			in := settle.WalletInput{Tx: src, Vout: 0, KeyID: r.KeyID, Counterparty: keys.Other(payer)}
			sat, _, err := settle.AddTokenInput(transaction.NewTransaction(), s.x.d, in)
			if err != nil || sat != r.Sat {
				t.Fatalf("%s %s: %d sat, %v", r.Kind, r.KeyID, sat, err)
			}
			n++
		}
		return n
	}
	if n := check(s.out["p1"].pcfg.StatePath, "net"); n == 0 {
		t.Fatal("no net token paid to X on file")
	}
	// P1 never receives a net payment on this link: its half lists none.
	if refs, err := Tokens(s.in["p1"].pcfg.StatePath); err != nil || len(refs) != 0 {
		t.Fatalf("P1's half: %+v %v", refs, err)
	}
	cust := filepath.Join(s.x.cfg.StateDir, s.cust.Channel().String()+".json")
	t.Logf("customer tokens: %d", check(cust, "settlement"))
}

// TestNetTokensKept: periods the peer paid that leave the done list stay
// on file (net_tokens) for the sweeper, bounded by maxNetTokens, oldest
// dropped; periods this station paid or with no payment are not kept, and
// Tokens lists every kept one under its period's key id.
func TestNetTokensKept(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s := l.stA.Pays
	chID := s.Channel().String()
	s.mu.Lock()
	total := uint64(maxNetTokens + 3*maxNetDone)
	for p := uint64(1); p <= total; p++ {
		r := &netRec{Period: p, State: netSettled, Payer: "b", Sat: 10, Txid: fmt.Sprintf("%064x", p)}
		switch p % 3 {
		case 1:
			r.Self = true
		case 2:
			r.Payer, r.Sat, r.Txid, r.State = "none", 0, "", netNone
		}
		s.netPutLocked(r)
	}
	kept := s.snap.NetTokens
	s.snap.NetPaid = chID // any paired id: the key ids follow it
	s.mu.Unlock()
	// Of the periods past the done list, one in three is the peer's.
	want := min(int(total-maxNetDone)/3, maxNetTokens)
	if len(kept) != want || kept[len(kept)-1].Period != total-maxNetDone-((total-maxNetDone)%3) {
		t.Fatalf("kept %d (want %d), last %+v", len(kept), want, kept[len(kept)-1])
	}
	for _, k := range kept {
		if k.Period%3 != 0 {
			t.Fatalf("kept period %d", k.Period)
		}
	}
	s.mu.Lock()
	err := s.saveLocked()
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	refs, err := Tokens(s.cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != want+maxNetDone/3 {
		t.Fatalf("%d tokens listed", len(refs))
	}
	id, _ := keys.ParseChannelID(chID)
	if r := refs[0]; r.KeyID != keys.NetKeyID(id, r.Period) || r.Period != kept[0].Period {
		t.Fatalf("first: %+v", r)
	}
}
