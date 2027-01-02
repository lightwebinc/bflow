package station

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/internal/channel"
)

// payerClean checks that the audit of the payer's state file has no finding.
func (r *rig) payerClean() {
	r.t.Helper()
	if rep := r.audit(r.pcfg.StatePath); !rep.OK() {
		r.t.Fatalf("the payer's file: paid %d, returned %d, floor %d, findings %q", rep.PaidSat, rep.ReturnedSat, rep.FloorSat, rep.Findings)
	}
}

// A payee returned owed credit in two parts from its own wallet and the
// channel closed. The audit of the payer's file counts both and has no
// finding. It notes that it does not know the coins they spend. Faults
// planted in that file are still found.
func TestAuditPayerReturns(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	w := r.payeeWallet()
	w.short.Store(1_500)
	r.start()
	r.rolled(true)
	r.sweepRoll()
	r.link.Close()
	r.mineUntil(2)
	for range 4 {
		r.payee().Step(r.ctx)
		r.mine()
	}
	r.restart()
	r.idle(4)
	r.closeUntil(4)
	owed := r.payee().Info().OwedReturns
	if len(owed) != 2 || len(owed[0].Coins) == 0 {
		t.Fatalf("returns %+v", owed)
	}
	q, p := r.audit(r.payeeState()), r.audit(r.pcfg.StatePath)
	if !q.OK() || !p.OK() || p.PaidSat != q.PaidSat || p.ReturnedSat != q.ReturnedSat || len(q.Notes) != 0 || len(p.Notes) == 0 || !strings.Contains(p.Notes[0], "does not know") {
		t.Fatalf("payee %+v\npayer %+v", q, p)
	}

	// returnOf is the payer's journal entry and credit record of return 1.
	returnOf := func(m map[string]any) (ops []any, at int, body map[string]any, cr map[string]any) {
		ops = m["ops"].([]any)
		for i, o := range ops {
			if b, ok := o.(map[string]any)["a"].(map[string]any); ok && o.(map[string]any)["k"] == opCreditReturned && b["refund_txid"] == owed[0].Txid {
				at, body = i, b
			}
		}
		for _, c := range m["snap"].(map[string]any)["credits"].([]any) {
			if c.(map[string]any)["txid"] == owed[0].Txid {
				cr = c.(map[string]any)
			}
		}
		if body == nil || cr == nil {
			t.Fatalf("return %s is not in the payer's file", owed[0].Txid)
		}
		return ops, at, body, cr
	}
	settled := r.payer.Info().Settlements[0]
	for _, tc := range []struct {
		name, want string
		plant      func(m map[string]any)
	}{
		{"return that spends the payer's coin", "the payer's own coin", func(m map[string]any) {
			_, _, b, cr := returnOf(m)
			for _, v := range []map[string]any{b, cr} {
				v["refund_txid"], v["refund_sat"] = settled.Txid, settled.Out0Sat
			}
			cr["txid"] = settled.Txid
		}},
		{"refund of an empty leg that spends a foreign coin", "does not spend settlement tokens", func(m map[string]any) {
			ops, i, _, _ := returnOf(m) // no CREDIT_RETURNED in the journal
			m["ops"] = append(ops[:i:i], ops[i+1:]...)
		}},
		{"return of another amount", "does not return", func(m map[string]any) {
			_, _, b, cr := returnOf(m)
			b["refund_sat"], cr["refund_sat"] = owed[0].RefundSat+1, owed[0].RefundSat+1
		}},
		{"return not on chain", "not proven on chain", func(m map[string]any) {
			_, _, b, cr := returnOf(m)
			id := chainhash.Hash{1}.String()
			b["refund_txid"], cr["txid"] = id, id
		}},
		{"credit still owed back", "still owed back", func(m map[string]any) {
			ops, i, _, cr := returnOf(m)
			m["ops"] = append(ops[:i:i], ops[i+1:]...)
			cr["owed_sat"], cr["refund_sat"] = owed[0].RefundSat, 0
			delete(cr, "sent")
			delete(cr, "txid")
		}},
	} {
		rep := r.audit(editState(t, r.pcfg.StatePath, tc.plant))
		if rep.OK() || !strings.Contains(strings.Join(rep.Findings, "\n"), tc.want) {
			b, _ := json.Marshal(rep)
			t.Errorf("%s: not found: %s", tc.name, b)
		}
	}
}

// Credit the payee could not return when it settled leg 2, and does not
// return while the payer is back: the payer's file says it is owed. The close returns it, and the
// file then says so, with no finding.
func TestAuditPayerCreditOwed(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.pcfg.Policy.RefundBlocks = 12
	fl := &flakyBEEF{Chain: r.qcfg.Chain}
	r.qcfg.Chain = fl
	r.start()
	_, _, owed := r.owedLater(fl)
	r.pcfg.Policy.RefundBlocks = 60
	r.restart()
	r.idle(1)
	rep := r.audit(r.pcfg.StatePath)
	if len(rep.Findings) != 1 || !strings.Contains(rep.Findings[0], "still owed back") || rep.PaidSat < rep.FloorSat+owed-channel.DustSat {
		t.Fatalf("owed %d, paid %d, floor %d, findings %q; credits %+v", owed, rep.PaidSat, rep.FloorSat, rep.Findings, r.payer.Info().Credits)
	}
	fl.on.Store(false)
	r.closeUntil(4)
	r.payerClean()
	for _, cr := range r.payer.Info().Credits {
		if cr.OwedSat != 0 {
			t.Fatalf("the payer's record still says owed: %+v", cr)
		}
	}
	if n := r.payer.Info().Results["credit_short"]; n != 0 {
		t.Fatalf("credit_short is still %d", n)
	}
}
