package realchain

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/station"
)

// liveKey is a fresh identity key for one live run. With BFLOW_LIVE_KEYS it
// is written there (0600, never printed), so that the coin the run leaves at
// keys derived from it can be found again.
func liveKey(t *testing.T, name string) *keys.LocalDeriver {
	t.Helper()
	priv, err := ec.NewPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	if dir := os.Getenv("BFLOW_LIVE_KEYS"); dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, time.Now().UTC().Format("20060102T150405Z")+"-"+name+".key")
		if err := os.WriteFile(path, []byte(hex.EncodeToString(priv.Serialize())+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s identity key kept in %s", name, path)
	}
	d, err := keys.NewLocalDeriver(priv)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// fee is a transaction's fee when every input's parent is at hand.
func fee(tx *transaction.Transaction) (uint64, bool) {
	var in, out uint64
	for _, i := range tx.Inputs {
		if i.SourceTransaction == nil || int(i.SourceTxOutIndex) >= len(i.SourceTransaction.Outputs) {
			return 0, false
		}
		in += i.SourceTransaction.Outputs[i.SourceTxOutIndex].Satoshis
	}
	for _, o := range tx.Outputs {
		out += o.Satoshis
	}
	if in < out {
		return 0, false
	}
	return in - out, true
}

// TestLiveChannel runs one prepaid channel on a real chain: a BRC-100
// wallet funds the leg, the payer pays for three periods, the close settles
// on chain, the mined settlement is checked by SPV against the header
// source, and the payee then spends the settlement's commitment token to
// its own key and waits for that spend to be mined. It spends real coin of that chain (about 7,100 sat from the
// wallet, plus the wallet's own fee), so it runs only when asked:
//
//	BFLOW_LIVE=1
//	BFLOW_LIVE_HEADERS   header source, e.g. http://127.0.0.1:8090
//	BFLOW_LIVE_SETTLE    broadcaster, e.g. arcade:http://192.0.2.10:8080
//	BFLOW_LIVE_VIEW      chain view, e.g. asset:http://192.0.2.11:8090
//	BFLOW_LIVE_WALLET    wallet, e.g. json+http://127.0.0.1:3321
//	BFLOW_LIVE_REGTEST=1 when the chain is a private test chain
//	BFLOW_LIVE_KEYS      optional directory to keep the run's two keys in
//	BFLOW_LIVE_WAIT      optional wait for each block (default 12m)
//
// It mines nothing: it waits for the chain's own blocks.
func TestLiveChannel(t *testing.T) {
	if os.Getenv("BFLOW_LIVE") != "1" {
		t.Skip("set BFLOW_LIVE=1 (and BFLOW_LIVE_HEADERS, _SETTLE, _VIEW, _WALLET) to run on a real chain")
	}
	cfg := Config{
		HeaderSource: os.Getenv("BFLOW_LIVE_HEADERS"), Settle: os.Getenv("BFLOW_LIVE_SETTLE"), View: os.Getenv("BFLOW_LIVE_VIEW"),
		Regtest: os.Getenv("BFLOW_LIVE_REGTEST") == "1",
		Note:    func(f string, a ...any) { t.Logf("note: "+f, a...) },
	}
	walletURL := os.Getenv("BFLOW_LIVE_WALLET")
	if cfg.HeaderSource == "" || cfg.Settle == "" || cfg.View == "" || walletURL == "" {
		t.Fatal("BFLOW_LIVE_HEADERS, BFLOW_LIVE_SETTLE, BFLOW_LIVE_VIEW and BFLOW_LIVE_WALLET are all required")
	}
	wait := 12 * time.Minute
	if s := os.Getenv("BFLOW_LIVE_WAIT"); s != "" {
		var err error
		if wait, err = time.ParseDuration(s); err != nil || wait <= 0 {
			t.Fatalf("BFLOW_LIVE_WAIT: %v", err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*wait+5*time.Minute)
	defer cancel()

	// Two chains, as a payer and a payee in two processes would have.
	payerChain, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	payeeChain, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	payerD, payeeD := liveKey(t, "payer"), liveKey(t, "payee")
	w, err := OpenWallet(walletURL, cfg.Regtest, payerD, testNeed, payerChain, cfg.Note)
	if err != nil {
		t.Fatal(err)
	}
	var payment *transaction.Transaction
	keep := w.Keep
	w.Keep = func(tx *transaction.Transaction) { payment = tx; keep(tx) }
	tip, err := payerChain.CurrentHeight(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("header source tip %d; payer %s, payee %s", tip, keys.PubKeyHex(payerD.IdentityKey()), keys.PubKeyHex(payeeD.IdentityKey()))

	r := newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w)
	t.Logf("channel %s", r.c.ChannelID)
	funding, settlement := r.run(wait, func() {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	})

	// A third chain that never saw the channel audits what was mined.
	auditor, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	fund, set := r.audit(auditor, funding, settlement)
	if payment != nil {
		line := "wallet payment " + payment.TxID().String()
		if f, ok := fee(payment); ok {
			t.Logf("%s: %d sat to the payer's key, wallet fee %d sat", line, payment.Outputs[0].Satoshis, f)
		} else {
			t.Logf("%s: %d sat to the payer's key (wallet fee not known: its inputs' parents are not in its answer)", line, payment.Outputs[0].Satoshis)
		}
	}
	var outs []string
	for i, o := range set.Tx.Outputs {
		outs = append(outs, fmt.Sprintf("output %d %d sat", i, o.Satoshis))
	}
	var setOut uint64
	for _, o := range set.Tx.Outputs {
		setOut += o.Satoshis
	}
	var fundOut uint64
	for _, o := range fund.Tx.Outputs {
		fundOut += o.Satoshis
	}
	t.Logf("funding %s: height %d, %d confirmation(s), deposit %d sat, change %d sat, fee %d sat",
		funding, fund.BlockHeight, fund.Confirmations, fund.Tx.Outputs[0].Satoshis, fundOut-fund.Tx.Outputs[0].Satoshis, testNeed-fundOut)
	t.Logf("settlement %s: height %d, %d confirmation(s), %s, fee %d sat",
		settlement, set.BlockHeight, set.Confirmations, strings.Join(outs, ", "), testDeposit-setOut)
	// The payee collects: it spends the close's commitment token, output 0
	// of the settlement, alone to its own key, and the chain mines it.
	ch, err := r.c.Channel()
	if err != nil {
		t.Fatal(err)
	}
	spend := collect(t, ctx, payeeChain, payeeD, set.Tx, keys.CloseKeyID(ch), payerD.IdentityKey(), wait, func() {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	})
	t.Logf("wallet asked for %d sat in all; left on chain at keys of this run: %d sat at the payee's identity key (token spend %s, the %d sat of the close less its %d sat fee), %d sat payer settlement change, %d sat payer funding change",
		w.Asked(), spend.Outputs[0].Satoshis, spend.TxID(), set.Tx.Outputs[0].Satoshis, collectFeeSat, setOut-set.Tx.Outputs[0].Satoshis, fundOut-fund.Tx.Outputs[0].Satoshis)
}

// liveRig opens a re-anchoring channel on the real chain the BFLOW_LIVE
// settings name, funded by the wallet within a budget of one leg.
func liveRig(t *testing.T, name string) (r *rig, cfg Config, w *Wallet, wait time.Duration, block func()) {
	t.Helper()
	return liveRigWith(t, name, testNeed, reanchoring)
}

// liveRigWith is liveRig with the wallet's budget and the channel's options
// named.
func liveRigWith(t *testing.T, name string, budget uint64, opt func(*contract.Contract, *station.Policy)) (r *rig, cfg Config, w *Wallet, wait time.Duration, block func()) {
	t.Helper()
	cfg, walletURL, wait := liveConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*wait+5*time.Minute)
	t.Cleanup(cancel)
	payerChain, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	payeeChain, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	payerD, payeeD := liveKey(t, name+"-payer"), liveKey(t, name+"-payee")
	if w, err = OpenWallet(walletURL, cfg.Regtest, payerD, budget, payerChain, cfg.Note); err != nil {
		t.Fatal(err)
	}
	keep := w.Keep
	w.Keep = func(tx *transaction.Transaction) {
		line := "wallet payment " + tx.TxID().String()
		if f, ok := fee(tx); ok {
			t.Logf("%s: %d sat to the payer's key, wallet fee %d sat", line, tx.Outputs[0].Satoshis, f)
		} else {
			t.Logf("%s: %d sat to the payer's key (wallet fee not known: its inputs' parents are not in its answer)", line, tx.Outputs[0].Satoshis)
		}
		keep(tx)
	}
	tip, err := payerChain.CurrentHeight(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("header source tip %d; payer %s, payee %s", tip, keys.PubKeyHex(payerD.IdentityKey()), keys.PubKeyHex(payeeD.IdentityKey()))
	r = newRig(t, ctx, payerD, payeeD, payerChain, payeeChain, w, opt)
	t.Logf("channel %s", r.c.ChannelID)
	block = func() {
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
	return r, cfg, w, wait, block
}

// liveConfig reads the BFLOW_LIVE settings, skipping the test when
// BFLOW_LIVE is not 1: the chain's settings, the wallet and the wait for
// each block.
func liveConfig(t *testing.T) (cfg Config, walletURL string, wait time.Duration) {
	t.Helper()
	if os.Getenv("BFLOW_LIVE") != "1" {
		t.Skip("set BFLOW_LIVE=1 (and BFLOW_LIVE_HEADERS, _SETTLE, _VIEW, _WALLET) to run on a real chain")
	}
	cfg = Config{
		HeaderSource: os.Getenv("BFLOW_LIVE_HEADERS"), Settle: os.Getenv("BFLOW_LIVE_SETTLE"), View: os.Getenv("BFLOW_LIVE_VIEW"),
		Regtest: os.Getenv("BFLOW_LIVE_REGTEST") == "1",
		Note:    func(f string, a ...any) { t.Logf("note: "+f, a...) },
	}
	walletURL = os.Getenv("BFLOW_LIVE_WALLET")
	if cfg.HeaderSource == "" || cfg.Settle == "" || cfg.View == "" || walletURL == "" {
		t.Fatal("BFLOW_LIVE_HEADERS, BFLOW_LIVE_SETTLE, BFLOW_LIVE_VIEW and BFLOW_LIVE_WALLET are all required")
	}
	wait = 12 * time.Minute
	if s := os.Getenv("BFLOW_LIVE_WAIT"); s != "" {
		var err error
		if wait, err = time.ParseDuration(s); err != nil || wait <= 0 {
			t.Fatalf("BFLOW_LIVE_WAIT: %v", err)
		}
	}
	return cfg, walletURL, wait
}

// TestLiveReanchor runs one prepaid channel on a real chain through two
// cooperative re-anchors and a close: the wallet funds leg 1 and is not
// asked again, legs 2 and 3 are output 1 of the settlement before them, and
// each serves before its settlement is mined. A chain that only reads then
// audits the channel with no key from each side's state file, one leaf is
// proven against a mined re-anchor, and the claim, run from the payee's
// state file on a chain of its own, finds the close settlement mined and
// does nothing more. It takes the settings TestLiveChannel does, spends the
// same coin (about 7,100 sat from the wallet, plus the wallet's own fee) and
// waits for four of the chain's blocks. It mines nothing.
func TestLiveReanchor(t *testing.T) {
	r, cfg, w, wait, block := liveRig(t, "reanchor")
	ctx := r.ctx
	r.runReanchor(wait, block, true)
	pi := r.payer.Info()
	if w.Asked() != testNeed {
		t.Fatalf("the wallet was asked for %d sat, want %d once", w.Asked(), testNeed)
	}
	t.Logf("funding %s: deposit %d sat", pi.Legs[0].FundingTxid, pi.Legs[0].DepositSat)

	// A chain that only reads and never saw the channel audits it.
	reader, err := OpenReader(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	rep := r.auditChannel(reader, r.payeeState(), "reanchor", "reanchor", "close")
	r.auditChannel(reader, r.pcfg.StatePath, "reanchor", "reanchor", "close")
	fees, change := liveSums(t, rep)

	// The claim, from the payee's state file on a chain of its own.
	claimChain, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, st := r.claim(claimChain, wait, block)
	if st.Txid != pi.Settlements[2].Txid {
		t.Fatalf("the claim reports %s, the close is %s", st.Txid, pi.Settlements[2].Txid)
	}
	t.Logf("wallet asked for %d sat in all, once; deposit %d sat = %d sat paid to the payee's keys (three outputs) + %d sat settlement fees + %d sat payer change; funding change and fee %d sat",
		w.Asked(), testDeposit, rep.PaidSat, fees, change, testNeed-testDeposit)
}

// liveSums checks that the audited settlements account for the whole
// deposit (paid, unused credit returned, fees and change), and returns the fees and the payer's last change.
func liveSums(t *testing.T, rep *station.AuditReport) (fees, change uint64) {
	t.Helper()
	for _, l := range rep.Settlements {
		fees += l.FeeSat
	}
	last := rep.Settlements[len(rep.Settlements)-1]
	change = last.InputSat - last.Out0Sat - last.FeeSat
	if rep.Settlements[0].InputSat != testDeposit || rep.PaidSat+rep.ReturnedSat+fees+change != testDeposit {
		t.Fatalf("deposit %d: paid %d, returned %d, fees %d, change %d", testDeposit, rep.PaidSat, rep.ReturnedSat, fees, change)
	}
	return fees, change
}

// TestLiveRoll runs one prepaid channel on a real chain across a leg roll:
// the payee asks to settle leg 1, the wallet funds leg 2, and once leg 2 is
// in a block the payee settles leg 1. The payer pays on leg 2 at once,
// before that settlement is mined, and the gate stays funded; the
// settlement is verified at the next block, the channel is closed, and a
// chain that only reads audits it. It takes the settings TestLiveChannel
// does, spends the coin of two legs (about 14,200 sat from the wallet, plus
// the wallet's own fees) and waits for four of the chain's blocks. It mines
// nothing.
func TestLiveRoll(t *testing.T) {
	r, cfg, w, wait, block := liveRigWith(t, "roll", 2*testNeed, rolling)
	r.runRoll(wait, block, false)
	if w.Asked() != 2*testNeed {
		t.Fatalf("the wallet was asked for %d sat, want %d in two payments", w.Asked(), 2*testNeed)
	}
	reader, err := OpenReader(r.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	rep := r.auditChannel(reader, r.payeeState(), "commitment", "close")
	r.auditChannel(reader, r.pcfg.StatePath, "commitment", "close")
	t.Logf("wallet asked for %d sat in all, twice; %d sat paid to the payee's keys in two settlements", w.Asked(), rep.PaidSat)
}

// TestLiveClaim runs the same channel through two cooperative re-anchors,
// then the payer goes silent on leg 3 and the payee's daemon stops. The
// claim, from the payee's state file and on a chain of its own that never
// saw the channel, completes the smallest commitment held on leg 3 that
// covers the settled floor, returns the rest to the payer, broadcasts it and
// waits for the block; the audit follows. Same settings and coin as
// TestLiveReanchor. It mines nothing.
func TestLiveClaim(t *testing.T) {
	r, cfg, w, wait, block := liveRig(t, "claim")
	ctx := r.ctx
	r.runReanchor(wait, block, false)
	best := r.payee().Info()
	claimChain, err := Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, st := r.claim(claimChain, wait, block)
	if st.Leg != 3 || st.Reason != "claim" || st.Cumulative < best.Floor || st.Cumulative > best.BestCum {
		t.Fatalf("claim %+v, best %d, floor %d", st, best.BestCum, best.Floor)
	}
	reader, err := OpenReader(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	rep := r.auditChannel(reader, r.payeeState(), "reanchor", "reanchor", "commitment")
	fees, change := liveSums(t, rep)
	if rep.PaidSat+rep.ReturnedSat != st.Cumulative || rep.PaidSat < best.Floor || w.Asked() != testNeed {
		t.Fatalf("audit paid %d returned %d, claimed %d, floor %d; wallet asked %d", rep.PaidSat, rep.ReturnedSat, st.Cumulative, best.Floor, w.Asked())
	}
	t.Logf("wallet asked for %d sat in all, once; deposit %d sat = %d sat paid to the payee's keys (three outputs) + %d sat settlement fees + %d sat payer change; funding change and fee %d sat",
		w.Asked(), testDeposit, rep.PaidSat, fees, change, testNeed-testDeposit)
}
