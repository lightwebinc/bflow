package station

import (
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
