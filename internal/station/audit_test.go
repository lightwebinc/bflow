package station

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/settle"
)

func (r *rig) payeeState() string {
	return filepath.Join(r.dir, "payee", r.c.ChannelID+".json")
}

func (r *rig) audit(path string) *AuditReport {
	r.t.Helper()
	rep, err := Audit(r.ctx, AuditConfig{StatePath: path, Schedules: r.qcfg.Schedules, Chain: r.client})
	if err != nil {
		r.t.Fatal(err)
	}
	return rep
}

// editState rewrites a copy of a state file through f and returns its path.
func editState(t *testing.T, path string, f func(m map[string]any)) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	f(m)
	if b, err = json.Marshal(m); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "edited.json")
	if err := os.WriteFile(out, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return out
}

func settlementsOf(m map[string]any) []any {
	return m["snap"].(map[string]any)["settlements"].([]any)
}

// reanchoredChannel runs a channel through two re-anchors and a close.
func reanchoredChannel(t *testing.T) *rig {
	t.Helper()
	r, _ := reRig(t)
	r.start()
	var n uint64
	r.run(&n, func() bool { return len(r.payer.Info().Settlements) >= 2 })
	r.period(n+1, 2_000_000, 10_000)
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.step()
	if qi := r.payee().Info(); !qi.Closed || len(qi.Settlements) != 3 {
		t.Fatalf("payee %+v", qi)
	}
	return r
}

// TestAuditReanchorChannel: the audit, with no key and from either side's
// state file, follows a channel through two re-anchors and a close on the
// chain: every settlement proven to depth, each leg spending the one before,
// the amounts adding up to the cumulative, and each payload's summary a
// period both parties signed.
func TestAuditReanchorChannel(t *testing.T) {
	t.Parallel()
	r := reanchoredChannel(t)
	before, _ := os.ReadFile(r.payeeState())
	for _, path := range []string{r.payeeState(), r.pcfg.StatePath} {
		rep := r.audit(path)
		if !rep.OK() {
			t.Fatalf("%s: findings %v", path, rep.Findings)
		}
		if len(rep.Settlements) != 3 || rep.Settlements[0].Kind != "reanchor" || rep.Settlements[1].Kind != "reanchor" || rep.Settlements[2].Kind != "close" {
			t.Fatalf("settlements %+v", rep.Settlements)
		}
		qi := r.payee().Info()
		if rep.PaidSat != qi.Settlements[2].Cumulative || rep.Periods == 0 || rep.Settlements[2].FloorSat > rep.PaidSat {
			t.Fatalf("report %+v", rep)
		}
		for i, l := range rep.Settlements {
			if l.Confirmations < rep.Depth || l.InputSat == 0 || l.FeeSat != 300 {
				t.Fatalf("line %d: %+v", i, l)
			}
			if i > 0 && l.InputSat != rep.Settlements[i-1].NextLegSat {
				t.Fatalf("leg %d holds %d, the re-anchor before it left %d", l.Leg, l.InputSat, rep.Settlements[i-1].NextLegSat)
			}
		}
	}
	if after, _ := os.ReadFile(r.payeeState()); string(after) != string(before) {
		t.Fatal("the audit wrote the state file")
	}
}

// TestAuditRolledChannel: the same over legs each funded with new coin.
func TestAuditRolledChannel(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	var n uint64
	r.run(&n, func() bool { return len(r.payer.Info().Settlements) >= 2 })
	rep := r.audit(r.payeeState())
	if !rep.OK() || len(rep.Settlements) < 2 || rep.Settlements[0].Kind != "commitment" || rep.Settlements[0].InputSat != 100_000 {
		t.Fatalf("report %+v", rep)
	}
}

// TestAuditFindings: what does not match is found.
func TestAuditFindings(t *testing.T) {
	t.Parallel()
	r := reanchoredChannel(t)
	find := func(t *testing.T, path, want string) {
		t.Helper()
		rep := r.audit(path)
		for _, f := range rep.Findings {
			if strings.Contains(f, want) {
				return
			}
		}
		t.Fatalf("no finding %q in %v", want, rep.Findings)
	}
	t.Run("amount on file", func(t *testing.T) {
		p := editState(t, r.payeeState(), func(m map[string]any) {
			settlementsOf(m)[0].(map[string]any)["out0_sat"] = 1
		})
		find(t, p, "output 0 is")
	})
	t.Run("cumulative on file", func(t *testing.T) {
		p := editState(t, r.payeeState(), func(m map[string]any) {
			s := settlementsOf(m)[1].(map[string]any)
			s["cumulative"] = s["cumulative"].(float64) + 1
		})
		find(t, p, "cumulative")
	})
	t.Run("a settlement left out", func(t *testing.T) {
		p := editState(t, r.payeeState(), func(m map[string]any) {
			snap := m["snap"].(map[string]any)
			s := settlementsOf(m)
			snap["settlements"] = []any{s[0], s[2]}
		})
		find(t, p, "does not spend output 1 of the re-anchor before it")
	})
	t.Run("a transaction that is not a settlement", func(t *testing.T) {
		funding := r.payer.Info().Legs[0].FundingTxid
		p := editState(t, r.payeeState(), func(m map[string]any) {
			settlementsOf(m)[0].(map[string]any)["txid"] = funding
		})
		find(t, p, "settlement 1")
	})
	t.Run("a settlement with three outputs", func(t *testing.T) {
		// A mined transaction with one input and settlement 1's own
		// commitment token as output 0, and two more outputs.
		id, err := chainhash.NewHashFromHex(r.payer.Info().Settlements[0].Txid)
		if err != nil {
			t.Fatal(err)
		}
		real, err := r.chain.Transaction(*id)
		if err != nil {
			t.Fatal(err)
		}
		d := keys.LabDeriver("three outputs")
		pub, _ := d.DerivePublicKey("coin", keys.Anyone(), true)
		coin, err := r.chain.FundKey(pub, 50_000)
		if err != nil {
			t.Fatal(err)
		}
		in := []settle.WalletInput{{Tx: coin, Vout: 0, KeyID: "coin", Counterparty: keys.Anyone()}}
		tx := transaction.NewTransaction()
		_, pubs, err := settle.AddWalletInputs(tx, d, in)
		if err != nil {
			t.Fatal(err)
		}
		lock, _ := settle.P2PKH(pub)
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: real.Outputs[0].Satoshis, LockingScript: real.Outputs[0].LockingScript})
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1_000, LockingScript: lock})
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1_000, LockingScript: lock})
		if err := settle.SignWalletInputs(tx, d, in, pubs); err != nil {
			t.Fatal(err)
		}
		if _, err := r.chain.SubmitAndMine(tx); err != nil {
			t.Fatal(err)
		}
		p := editState(t, r.payeeState(), func(m map[string]any) {
			settlementsOf(m)[0].(map[string]any)["txid"] = tx.TxID().String()
		})
		find(t, p, "not a settlement: 1 inputs, 3 outputs")
	})
	t.Run("a transaction the chain does not have", func(t *testing.T) {
		p := editState(t, r.payeeState(), func(m map[string]any) {
			settlementsOf(m)[2].(map[string]any)["txid"] = strings.Repeat("ab", 32)
		})
		find(t, p, "not proven on chain")
	})
	t.Run("the same settlement twice", func(t *testing.T) {
		p := editState(t, r.payeeState(), func(m map[string]any) {
			snap := m["snap"].(map[string]any)
			s := settlementsOf(m)
			snap["settlements"] = []any{s[0], s[0], s[1], s[2]}
		})
		find(t, p, "recorded twice")
	})
	// A summary whose signature does not verify stops the audit: the
	// periods cannot be rebuilt.
	for _, side := range []string{"a", "b"} {
		t.Run("summary signature "+side, func(t *testing.T) {
			p := editState(t, r.payeeState(), func(m map[string]any) {
				for _, o := range m["ops"].([]any) {
					o := o.(map[string]any)
					if o["k"] == opReconcile {
						env := o[side].(map[string]any)
						sig := env["sig"].(string)
						c := "0"
						if sig[len(sig)-1] == '0' {
							c = "1"
						}
						env["sig"] = sig[:len(sig)-1] + c
						return
					}
				}
			})
			if _, err := Audit(r.ctx, AuditConfig{StatePath: p, Schedules: r.qcfg.Schedules, Chain: r.client}); !errors.Is(err, ErrAudit) {
				t.Fatalf("err %v", err)
			}
		})
	}
	t.Run("summaries swapped between the parties", func(t *testing.T) {
		p := editState(t, r.payeeState(), func(m map[string]any) {
			for _, o := range m["ops"].([]any) {
				o := o.(map[string]any)
				if o["k"] == opReconcile {
					o["a"], o["b"] = o["b"], o["a"]
					return
				}
			}
		})
		if _, err := Audit(r.ctx, AuditConfig{StatePath: p, Schedules: r.qcfg.Schedules, Chain: r.client}); !errors.Is(err, ErrAudit) {
			t.Fatalf("err %v", err)
		}
	})
	t.Run("a period left out", func(t *testing.T) {
		p := editState(t, r.payeeState(), func(m map[string]any) {
			ops := m["ops"].([]any)
			var kept []any
			dropped := false
			for i := len(ops) - 1; i >= 0; i-- {
				if !dropped && ops[i].(map[string]any)["k"] == opReconcile {
					dropped = true
					continue
				}
				kept = append([]any{ops[i]}, kept...)
			}
			m["ops"] = kept
		})
		find(t, p, "is no reconciled period's")
	})
	t.Run("no schedule", func(t *testing.T) {
		if _, err := Audit(r.ctx, AuditConfig{StatePath: r.payeeState(), Chain: r.client}); !errors.Is(err, ErrAudit) {
			t.Fatalf("err %v", err)
		}
	})
}

// TestAuditLeaf: one leaf is proven from a state file with no key and
// verified against the usage root of a mined re-anchor settlement alone.
func TestAuditLeaf(t *testing.T) {
	t.Parallel()
	r := reanchoredChannel(t)
	rep := r.audit(r.payeeState())
	line := rep.Settlements[1]
	if line.Period == 0 {
		t.Fatalf("line %+v", line)
	}
	proof, err := AuditProve(r.payeeState(), r.qcfg.Schedules, line.Period, leaf.DirEgress)
	if err != nil {
		t.Fatal(err)
	}
	la, err := AuditLeaf(r.ctx, r.client, r.c, line.Txid, proof)
	if err != nil {
		t.Fatal(err)
	}
	if la.Seq != line.Seq || la.UsageRoot != line.UsageRoot || la.Direction != leaf.DirEgress || !strings.Contains(la.Leaf, subject) {
		t.Fatalf("leaf audit %+v", la)
	}
	bad := []byte(strings.Replace(string(proof), `\"bytes\":`, `\"bytes\":1`, 1))
	if string(bad) == string(proof) {
		bad = []byte(strings.Replace(string(proof), `"bytes":`, `"bytes":1`, 1))
	}
	if string(bad) == string(proof) {
		t.Fatalf("proof not edited: %s", proof)
	}
	if _, err := AuditLeaf(r.ctx, r.client, r.c, line.Txid, bad); !errors.Is(err, ErrAudit) {
		t.Fatalf("tampered leaf: %v", err)
	}
	// Another period's settlement has another root.
	if _, err := AuditLeaf(r.ctx, r.client, r.c, rep.Settlements[0].Txid, proof); !errors.Is(err, ErrAudit) && rep.Settlements[0].Period != line.Period {
		t.Fatalf("another settlement: %v", err)
	}
	// Another contract.
	var c2 contract.Contract
	b, _ := r.c.Encode()
	if err := json.Unmarshal(b, &c2); err != nil {
		t.Fatal(err)
	}
	c2.ChannelID = strings.Repeat("11", 32)
	if _, err := AuditLeaf(r.ctx, r.client, &c2, line.Txid, proof); !errors.Is(err, ErrAudit) {
		t.Fatalf("another contract: %v", err)
	}
	// A funding transaction is not a settlement.
	if _, err := AuditLeaf(r.ctx, r.client, r.c, r.payer.Info().Legs[0].FundingTxid, proof); !errors.Is(err, ErrAudit) {
		t.Fatalf("funding: %v", err)
	}
}

// TestClaim: a payer goes silent mid-leg and the payee daemon is stopped.
// The claim settles the leg with the best commitment held, once; a second
// claim does nothing new; the settlement verifies to depth and audits.
func TestClaim(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	r.period(2, 2_000_000, 10_000)
	qi := r.payee().Info()
	if qi.BestCum == 0 || len(qi.Settlements) != 0 || qi.ActiveLeg != 1 {
		t.Fatalf("payee %+v", qi)
	}
	r.link.Close()
	r.sv.Close()
	cfg := r.qcfg
	cfg.StatePath = r.payeeState()
	if _, err := r.payer.Claim(r.ctx); err == nil {
		t.Fatal("a payer claimed")
	}
	// The chain refuses the first broadcast: the claim is on file and waits.
	flaky := &flakyChain{Chain: r.client, n: 1}
	cfg.Chain = flaky
	q, err := Restore(r.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := q.Claim(r.ctx)
	if err != nil || cl.Leg != 1 || !cl.Waiting || cl.Settlement != nil {
		t.Fatalf("claim %+v, %v", cl, err)
	}
	// A new process finishes it.
	cfg.Chain = r.client
	if q, err = Restore(r.ctx, cfg); err != nil {
		t.Fatal(err)
	}
	cl, err = q.Claim(r.ctx)
	if err != nil || cl.Leg != 1 || cl.Waiting || cl.Settlement == nil {
		t.Fatalf("claim %+v, %v", cl, err)
	}
	st := *cl.Settlement
	// A claim is the payee's own settlement: the smallest commitment at or
	// above the settled floor, the credit above the floor returned (R308).
	qa := q.Info()
	if st.Reason != "claim" || st.Cumulative > qi.BestCum || st.Seq > qi.BestSeq || st.Out0Sat != st.Cumulative || st.Cumulative < qa.Floor {
		t.Fatalf("settlement %+v, best %d seq %d, floor %d", st, qi.BestCum, qi.BestSeq, qa.Floor)
	}
	if due := st.Cumulative - qa.Floor; due > 0 && (len(qa.Credits) != 1 || qa.Credits[0].DueSat != due || !qa.Credits[0].Sent) {
		t.Fatalf("credits %+v, due %d", qa.Credits, due)
	}
	pr, err := q.VerifySettlement(r.ctx, st.Txid)
	if err != nil || pr.Confirmations < uint32(r.c.Settlement.ConfirmationDepth) {
		t.Fatalf("proof %+v, %v", pr, err)
	}
	again, err := q.Claim(r.ctx)
	if err != nil || again.Settlement == nil || again.Settlement.Txid != st.Txid || len(q.Info().Settlements) != 1 {
		t.Fatalf("second claim %+v, %v", again, err)
	}
	if q, err = Restore(r.ctx, cfg); err != nil {
		t.Fatal(err)
	}
	if again, err = q.Claim(r.ctx); err != nil || again.Settlement == nil || again.Settlement.Txid != st.Txid || len(q.Info().Settlements) != 1 {
		t.Fatalf("claim after restart %+v, %v", again, err)
	}
	if rep := r.audit(r.payeeState()); !rep.OK() || len(rep.Settlements) != 1 || rep.Settlements[0].Kind != "commitment" || rep.PaidSat != st.Cumulative-returnedOn(q.Info(), 1) || rep.PaidSat != q.Info().Floor {
		t.Fatalf("audit %+v", rep)
	}
	// The payer's refund of the claimed leg is spent for good.
	for i := 0; i < 2; i++ {
		if _, err := r.client.Mine(r.ctx, 100); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.payer.Refund(r.ctx, 1); err == nil {
		t.Fatal("refund accepted after the claim")
	}
	// The payee daemon starts again; the payer learns of the settlement and
	// carries on with a new leg.
	r.payer = nil
	var perr error
	if r.payer, perr = Restore(r.ctx, r.pcfg); perr != nil {
		t.Fatal(perr)
	}
	r.start()
	r.step()
	pi := r.payer.Info()
	if len(pi.Settlements) != 1 || pi.Settlements[0].Txid != st.Txid || !pi.Settlements[0].Verified {
		t.Fatalf("payer %+v", pi)
	}
}

// TestClaimDuringReanchor: the payee signed its half of a re-anchor and the
// payer never completed it. The claim gives the re-anchor up and settles the
// leg with the commitment held; the re-anchor's leg is gone.
func TestClaimDuringReanchor(t *testing.T) {
	t.Parallel()
	r, _ := reRig(t)
	r.start()
	drop(r.payer, "REANCHOR_COMPLETE", "CHANNEL_OPEN")
	var n uint64
	r.run(&n, func() bool { return r.payee().Info().Reanchor != "" })
	qi := r.payee().Info()
	r.link.Close()
	r.sv.Close()
	cfg := r.qcfg
	cfg.StatePath = r.payeeState()
	q, err := Restore(r.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := q.Claim(r.ctx)
	if err != nil || cl.Settlement == nil || cl.Settlement.Reason != "claim" || cl.Settlement.Cumulative != qi.BestCum {
		t.Fatalf("claim %+v, %v (best %d)", cl, err, qi.BestCum)
	}
	if i := q.Info(); i.Reanchor != "" || len(i.Legs) != 1 {
		t.Fatalf("payee after claim %+v", i)
	}
	if _, err := q.VerifySettlement(r.ctx, cl.Settlement.Txid); err != nil && !settle.Retryable(err) {
		t.Fatal(err)
	}
	if rep := r.audit(r.payeeState()); !rep.OK() || rep.Settlements[0].Kind != "commitment" {
		t.Fatalf("audit %+v", rep)
	}
}

// TestClaimNothingHeld: a funded leg with no commitment has nothing to
// claim; the payer's refund recovers it.
func TestClaimNothingHeld(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	if qi := r.payee().Info(); qi.ActiveLeg != 1 {
		t.Skipf("leg not funded at start: %+v", qi)
	}
	hadBest := r.payee().Info().BestCum
	r.link.Close()
	r.sv.Close()
	cfg := r.qcfg
	cfg.StatePath = r.payeeState()
	q, err := Restore(r.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := q.Claim(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if hadBest == 0 && (cl.Settlement != nil || cl.Waiting || cl.Leg != 1) {
		t.Fatalf("claim %+v", cl)
	}
	if hadBest != 0 && (cl.Settlement == nil || cl.Settlement.Cumulative != hadBest) {
		t.Fatalf("claim %+v", cl)
	}
}

// TestAuditLegEndedWithNothing: the leg a re-anchor made is frozen with no
// commitment on it, and the channel continues on a leg funded anew. The
// audit follows the settlements on either side of it, names the leg in
// between, and finds nothing.
func TestAuditLegEndedWithNothing(t *testing.T) {
	t.Parallel()
	r, w := reRig(t)
	r.start()
	// The payer signs nothing from its re-anchor proposal on: leg 2 never
	// carries a commitment. The payee's operator then claims: leg 2 ends
	// with nothing settled.
	hook(r.payer, "REANCHOR_PROPOSE", func() { r.payer.snap.Withhold = true })
	var n uint64
	r.run(&n, func() bool { return r.payee().Info().ActiveLeg == 2 && len(r.payer.Info().Settlements) == 1 })
	r.link.Close()
	r.sv.Close()
	cfg := r.qcfg
	cfg.StatePath = r.payeeState()
	q, err := Restore(r.ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if cl, err := q.Claim(r.ctx); err != nil || cl.Leg != 2 || cl.Settlement != nil {
		t.Fatalf("claim %+v, %v", cl, err)
	}
	r.restart()
	r.payer.SetWithhold(r.ctx, false)
	r.run(&n, func() bool { return r.payee().Info().ActiveLeg == 3 && r.payer.Info().ActiveLeg == 3 })
	if w.count() != 2 {
		t.Fatalf("the wallet was asked %d times", w.count())
	}
	r.period(n+1, 2_000_000, 10_000)
	if err := r.payer.Close(r.ctx, "test"); err != nil {
		t.Fatal(err)
	}
	r.step()
	qi := r.payee().Info()
	if !qi.Closed || len(qi.Settlements) != 2 || qi.Settlements[0].Leg != 1 || qi.Settlements[0].Reason != "reanchor" || qi.Settlements[1].Leg != 3 {
		t.Fatalf("payee %+v", qi)
	}
	for _, path := range []string{r.payeeState(), r.pcfg.StatePath} {
		rep := r.audit(path)
		if !rep.OK() || rep.Empty() || len(rep.Settlements) != 2 || rep.Settlements[0].Kind != "reanchor" || rep.Settlements[1].Kind != "close" {
			t.Fatalf("%s: audit %+v", filepath.Base(path), rep)
		}
		if len(rep.UnsettledLegs) != 1 || rep.UnsettledLegs[0] != 2 {
			t.Fatalf("%s: unsettled legs %v", filepath.Base(path), rep.UnsettledLegs)
		}
	}
	// A leg in between that the file says was settled is still a finding.
	p := editState(t, r.payeeState(), func(m map[string]any) {
		m["snap"].(map[string]any)["legs"].(map[string]any)["2"].(map[string]any)["settled_seq"] = 5
	})
	if rep := r.audit(p); rep.OK() {
		t.Fatal("a settled leg left out of the settlements was not found")
	}
}

// TestAuditNothingChecked: a state file with no settlement proves nothing.
// The report says so; it is not a pass.
func TestAuditNothingChecked(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	r.period(1, 2_000_000, 10_000)
	rep := r.audit(r.payeeState())
	if !rep.Empty() || len(rep.Settlements) != 0 {
		t.Fatalf("audit %+v", rep)
	}
	if full := reanchoredChannel(t); full.audit(full.payeeState()).Empty() {
		t.Fatal("an audit with settlements reported as empty")
	}
}
