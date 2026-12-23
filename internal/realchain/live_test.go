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

	"github.com/lightwebinc/bflow/core/keys"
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
// on chain, and the mined settlement is checked by SPV against the header
// source. It spends real coin of that chain (about 7,100 sat from the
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
	ctx, cancel := context.WithTimeout(context.Background(), 2*wait+5*time.Minute)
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
	w, err := OpenWallet(walletURL, payerD, testNeed, payerChain, cfg.Note)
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
	t.Logf("wallet asked for %d sat in all; left on chain at keys of this run: %d sat to the payee's close key, %d sat payer settlement change, %d sat payer funding change",
		w.Asked(), set.Tx.Outputs[0].Satoshis, setOut-set.Tx.Outputs[0].Satoshis, fundOut-fund.Tx.Outputs[0].Satoshis)
}
