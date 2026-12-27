package station

import (
	"errors"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/lane"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// closeTx is the close settlement on the lab chain, from the payee's record.
func closeTx(t *testing.T, r *rig) (Settlement, *transaction.Transaction) {
	t.Helper()
	qi := r.payee().Info()
	if !qi.Closed || len(qi.Settlements) == 0 {
		t.Fatalf("payee not closed: %+v", qi)
	}
	st := qi.Settlements[len(qi.Settlements)-1]
	if st.Seq != settle.SeqClose {
		t.Fatalf("last settlement is not the close: %+v", st)
	}
	id, err := chainhash.NewHashFromHex(st.Txid)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := r.chain.Transaction(*id)
	if err != nil {
		t.Fatal(err)
	}
	return st, tx
}

// activeLeg is the payer's active leg view.
func activeLeg(t *testing.T, r *rig) LegView {
	t.Helper()
	pi := r.payer.Info()
	for _, l := range pi.Legs {
		if l.Index == pi.ActiveLeg {
			return l
		}
	}
	t.Fatalf("no active leg view: %+v", pi)
	return LegView{}
}

// checkClose checks the money of a close of a leg with the given base,
// deposit and cumulative: output 0 is cumulative - base to the payee's
// close key, output 1 the deposit less output 0 and the settle fee to the
// payer's change, nothing created or lost (inputs = outputs + fee), and the
// audit from both state files agrees.
func checkClose(t *testing.T, r *rig, l LegView, wantOut0 uint64) {
	t.Helper()
	st, tx := closeTx(t, r)
	const fee = 300 // the rig's settle fee
	if len(tx.Outputs) != 2 || tx.Outputs[0].Satoshis != wantOut0 || st.Out0Sat != wantOut0 || st.Cumulative != l.Base+wantOut0 {
		t.Fatalf("close: %d outputs, out0 %d (on file %d, cumulative %d), want out0 %d over base %d", len(tx.Outputs), tx.Outputs[0].Satoshis, st.Out0Sat, st.Cumulative, wantOut0, l.Base)
	}
	if got, want := tx.Outputs[1].Satoshis, l.DepositSat-fee-wantOut0; got != want {
		t.Fatalf("payer change %d, want deposit %d - fee %d - out0 %d = %d", got, l.DepositSat, fee, wantOut0, want)
	}
	if tx.Outputs[0].Satoshis+tx.Outputs[1].Satoshis+fee != l.DepositSat {
		t.Fatal("close outputs plus fee do not add up to the deposit")
	}
	if !tx.Outputs[1].LockingScript.IsP2PKH() {
		t.Fatal("output 1 is not the payer's change")
	}
	if pi := r.payer.Info(); !pi.Closed || pi.BestCum != st.Cumulative {
		t.Fatalf("payer after close: %+v", pi)
	}
	for _, path := range []string{r.payeeState(), r.pcfg.StatePath} {
		rep := r.audit(path)
		// Paid in all: the close's cumulative, less the credit earlier
		// settlements carried that the close returned (R308).
		if !rep.OK() || rep.PaidSat+rep.ReturnedSat != st.Cumulative || rep.Settlements[len(rep.Settlements)-1].Kind != "close" {
			t.Fatalf("%s: audit %+v", path, rep)
		}
	}
	// The sweeper's list holds the close token, and the payee's key spends it.
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ref := range refs {
		if ref.Txid != st.Txid {
			continue
		}
		found = true
		payer, err := keys.ParsePubKeyHex(ref.Payer)
		if err != nil {
			t.Fatal(err)
		}
		in := settle.WalletInput{Tx: tx, Vout: 0, KeyID: ref.KeyID, Counterparty: keys.Other(payer)}
		sat, _, err := settle.AddTokenInput(transaction.NewTransaction(), r.qcfg.Deriver, in)
		if err != nil || sat != wantOut0 || ref.Sat != wantOut0 || ref.Kind != "close" {
			t.Fatalf("close token %+v: %d sat, %v", ref, sat, err)
		}
	}
	if !found {
		t.Fatalf("close token not listed for the sweep: %+v", refs)
	}
}

// R277: a leg with nothing owed above its settled base closes
// cooperatively: output 0 is the minimal close token (channel.CloseTokenSat,
// above the sweep's dust floor), output 1 the rest of the deposit less the
// settle fee to the payer, signed and verified as any close.
func TestZeroOwedCloseCooperative(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	// The payer's leg moves on LEG_SETTLED with its best as the next leg's
	// base. Withholding (no commitment signed) from period 2 on, the payer reaches that leg with nothing owed on it.
	zero := func() bool {
		pi := r.payer.Info()
		l := activeLeg(t, r)
		return pi.ActiveLeg > 1 && l.State == "funded" && pi.BestCum <= l.Base
	}
	for n := uint64(1); !zero(); n++ {
		if n > 16 {
			t.Fatalf("no zero-owed leg reached: %+v", r.payer.Info())
		}
		r.period(n, 2_000_000, 10_000)
		if n == 2 {
			r.payer.SetWithhold(r.ctx, true)
		}
	}
	l := activeLeg(t, r)
	// Until the close, the roll's token holds the credit it carried: the
	// sweeper must leave it.
	refs, err := Tokens(r.payeeState())
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) == 0 || refs[0].Held == "" {
		t.Fatalf("the roll's token is not held: %+v", refs)
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	r.step()
	if countEvents(r.payee(), "commitment_refused", "") != 0 {
		t.Fatalf("close refused: %v", r.payee().Events())
	}
	checkClose(t, r, l, channel.CloseTokenSat)
	if refs, err = Tokens(r.payeeState()); err != nil {
		t.Fatal(err)
	}
	for _, ref := range refs {
		if ref.Held != "" {
			t.Fatalf("token held after the close: %+v", ref)
		}
	}
	// The leg roll settled leg 1 at the payer's best and carried the credit
	// above the floor on as leg 2's base; nothing used it, so the close
	// returns it (R308): the payer pays the final floor and the close token.
	qi, pi := r.payee().Info(), r.payer.Info()
	due := l.Base - qi.Floor
	if l.Base <= qi.Floor || len(qi.Credits) != 1 || qi.Credits[0].DueSat != due || qi.Credits[0].RefundSat != due || !qi.Credits[0].Sent {
		t.Fatalf("credits %+v, base %d, floor %d", qi.Credits, l.Base, qi.Floor)
	}
	if len(pi.Credits) != 1 || pi.Credits[0].Txid != qi.Credits[0].Txid {
		t.Fatalf("payer credits %+v", pi.Credits)
	}
	if rep := r.audit(r.payeeState()); rep.PaidSat != qi.Floor+channel.CloseTokenSat || rep.ReturnedSat != due {
		t.Fatalf("audit %+v", rep)
	}
	p2, q2 := r.replayed()
	sameMoney(t, "payer", pi, p2)
	sameMoney(t, "payee", qi, q2)
}

// An ordinary close (something owed) pays what is owed, unchanged by R277:
// the final settled floor, not the best signed before it (R308).
func TestOwedCloseUnchanged(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for n := uint64(1); n <= 2; n++ {
		r.period(n, 2_000_000, 10_000)
	}
	l := activeLeg(t, r)
	pi := r.payer.Info()
	if pi.BestCum <= l.Base {
		t.Fatalf("nothing owed: %+v", pi)
	}
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.quiesce()
	r.step()
	st, _ := closeTx(t, r)
	qi := r.payee().Info()
	if st.Cumulative >= pi.BestCum || st.Cumulative != qi.Floor || st.Cumulative-l.Base == channel.CloseTokenSat || len(qi.Credits) != 0 {
		t.Fatalf("ordinary close cumulative %d, best before %d, floor %d, credits %+v", st.Cumulative, pi.BestCum, qi.Floor, qi.Credits)
	}
	checkClose(t, r, l, st.Cumulative-l.Base)
}

// The zero-owed close is exactly the close at base plus the token, with
// nothing owed above the base beyond the token; nothing else passes the cap
// exemption. What the payer signed before does not count (R308).
func TestZeroOwedCloseRule(t *testing.T) {
	t.Parallel()
	const base, tok = 34_280, channel.CloseTokenSat
	for _, c := range []struct {
		name       string
		seq        uint32
		cum, floor uint64
		want       bool
	}{
		{"zero owed", settle.SeqClose, base + tok, 32_000, true},
		{"floor at base", settle.SeqClose, base + tok, base, true},
		{"floor inside the token", settle.SeqClose, base + tok, base + 1, true},
		{"floor at the token", settle.SeqClose, base + tok, base + tok, true},
		{"one more than the token", settle.SeqClose, base + tok + 1, 32_000, false},
		{"one less than the token", settle.SeqClose, base + tok - 1, 32_000, false},
		{"not the close", 7, base + tok, 32_000, false},
		{"floor above the token", settle.SeqClose, base + tok, base + tok + 1, false},
	} {
		if got := channel.ZeroOwedClose(c.seq, c.cum, base, c.floor); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	if channel.ZeroOwedClose(settle.SeqClose, 0, ^uint64(0)-1, 0) {
		t.Error("overflowing base accepted")
	}
	for _, c := range []struct{ base, floor, want uint64 }{
		{base, 32_000, base + tok}, {base, base, base + tok}, {base, base + 5, base + tok}, {base, base + 100, base + 100},
	} {
		if got, ok := channel.SettledCumulative(c.base, c.floor); !ok || got != c.want {
			t.Errorf("SettledCumulative(%d, %d) = %d, want %d", c.base, c.floor, got, c.want)
		}
	}
}

// -settle-delay of one period or more, or negative, is refused.
func TestSettleDelayBounds(t *testing.T) {
	t.Parallel()
	for _, d := range []time.Duration{-time.Second, summary.ExampleContract("x", contract.SchemaUsageV1, []string{subject}, []string{contract.DirEgress}).Period()} {
		r := newRig(t, nil)
		r.pcfg.Policy.SettleDelay = d
		if _, err := NewPayer(r.pcfg); !errors.Is(err, ErrConfig) {
			t.Fatalf("settle delay %s: %v", d, err)
		}
	}
}

// An echo of an own summary that fails to send leaves the marker, so the
// next request on the same connection is echoed again.
func TestEchoMarkerAfterSend(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	s := r.payer
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.snap.Own[1]; !ok || s.conn == nil {
		t.Fatal("no own summary for period 1 or no connection")
	}
	s.echoedThrough = 0
	_ = s.conn.Close() // sends now fail on this connection
	s.echoOwnLocked(1)
	if s.echoedThrough != 0 {
		t.Fatalf("marker raised to %d by a failed echo", s.echoedThrough)
	}
	sent := 0
	s.sendTap = func(typ string, _ []byte) bool { sent++; return typ == lane.TypeMeterSummary }
	s.echoOwnLocked(1)
	if s.echoedThrough != 1 || sent != 1 {
		t.Fatalf("retry: marker %d, sent %d", s.echoedThrough, sent)
	}
	s.echoOwnLocked(1)
	if sent != 1 {
		t.Fatal("echoed twice after a successful send")
	}
	s.sendTap = nil
}
