package station

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"

	"github.com/lightwebinc/bflow/internal/channel"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/summary"
)

// coinCounter counts the coins a wallet hands over.
type coinCounter struct {
	Wallet
	n int
}

func (w *coinCounter) Inputs(ctx context.Context, sats uint64) ([]settle.WalletInput, *script.Script, error) {
	w.n++
	return w.Wallet.Inputs(ctx, sats)
}

// down closes both lanes and passes n periods with no lane, each metered
// on both stations: a pays the odd ones, b the even ones.
func (l *netLink) down(n int) {
	l.t.Helper()
	l.ab.link.Close()
	l.ba.link.Close()
	for i := 0; i < n; i++ {
		l.period++
		ab, ba := uint64(900_000), uint64(300_000)
		if l.period%2 == 0 {
			ab, ba = ba, ab
		}
		l.meterBoth(l.period, ab, ba)
		_, end, _ := summary.PeriodBounds(l.ab.c, l.period)
		l.clock.Set(end.Add(3 * time.Second))
		for _, h := range []*netHalf{l.ab, l.ba} {
			h.sv.Step(l.ctx)
			h.payer.Step(l.ctx)
		}
		for _, s := range []Sovereign{l.stA, l.stB} {
			if err := s.Step(l.ctx); err != nil {
				l.t.Fatal(err)
			}
		}
	}
}

// up connects both lanes again.
func (l *netLink) up() {
	l.t.Helper()
	for _, h := range []*netHalf{l.ab, l.ba} {
		var err error
		if h.link, err = h.payer.Connect(l.ctx, h.sv.Addr()); err != nil {
			l.t.Fatal(err)
		}
		l.t.Cleanup(h.link.Close)
	}
}

// recover steps, a second apart, until both ledgers are final through the
// last period, at most steps times; each is called after each step.
func (l *netLink) recover(steps int, each func(i int)) {
	l.t.Helper()
	for i := 0; ; i++ {
		a, _ := l.stA.NetThrough()
		b, _ := l.stB.NetThrough()
		if a == l.period && b == l.period {
			l.t.Logf("both ledgers final through period %d after %d steps", l.period, i)
			return
		}
		if i == steps {
			l.t.Fatalf("after %d steps the ledgers are final through %d and %d of %d", i, a, b, l.period)
		}
		l.clock.Set(l.clock.Now().Add(time.Second))
		l.step()
		if each != nil {
			each(i)
		}
	}
}

// paidOnce checks every period 1..period was paid by one transaction the
// two stations agree on, for one wallet coin each, with no credit.
func (l *netLink) paidOnce(coins int) {
	l.t.Helper()
	a, b := l.stA.Pays.snap.NetSettled, l.stB.Pays.snap.NetSettled
	if !maps.Equal(a, b) || len(a) != int(l.period) {
		l.t.Fatalf("settled periods: %d on a, %d on b, equal %v, want %d", len(a), len(b), maps.Equal(a, b), l.period)
	}
	if coins != int(l.period) {
		l.t.Fatalf("the wallets handed over %d coins for %d periods", coins, l.period)
	}
	for _, s := range []Sovereign{l.stA, l.stB} {
		sn := &s.Pays.snap
		if sn.NetCreditOwn != 0 || sn.NetCreditPeer != 0 || sn.NetCreditTotal != 0 || len(sn.NetLate) != 0 {
			l.t.Fatalf("credit or late tries: %+v %d", sn.NetCreditOwn, sn.NetCreditPeer)
		}
		if n := s.Pays.netUnackedLocked(); n != 0 {
			l.t.Fatalf("%d periods never acknowledged", n)
		}
		if len(sn.NetDone) > maxNetDone {
			l.t.Fatalf("%d final periods kept", len(sn.NetDone))
		}
		if st := s.Paid.Gate().Status(); st.State != enforce.StateFunded {
			l.t.Fatalf("gate %+v after the recovery", st)
		}
	}
}

// TestNetOutageRecovers: a link whose lanes are down for any number of
// periods, more than a station keeps of anything past the last reconciled
// one, reconciles and pays every one once the lanes are back, once each;
// also when the lanes drop again on the way, and a server with them.
func TestNetOutageRecovers(t *testing.T) {
	t.Parallel()
	for _, n := range []int{10, 2*maxPeerAhead + 12, maxNetOpen + 44} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			if n > 10 {
				sizeTest(t)
			}
			t.Parallel()
			l := newNetLink(t, nil)
			var ws []*coinCounter
			for _, h := range []*netHalf{l.ab, l.ba} {
				w := &coinCounter{Wallet: h.payer.cfg.Wallet}
				h.payer.cfg.Wallet = w
				ws = append(ws, w)
			}
			l.next(900_000, 300_000)
			l.down(n)
			l.up()
			l.recover(40+n, func(i int) {
				if i%5 == 3 && i < 20 {
					l.ab.link.Close()
					l.ba.link.Close()
					l.up()
				}
				for _, s := range []Sovereign{l.stA, l.stB} {
					if o, u := len(s.Pays.snap.Net), s.Pays.netUnackedLocked(); o+u > maxNetOpen {
						t.Fatalf("%d open and %d unacknowledged periods", o, u)
					}
				}
			})
			l.step() // the last acknowledgments
			l.paidOnce(ws[0].n + ws[1].n)
		})
	}
}

// TestNetUnackedStops: a peer that never acknowledges is paid for
// maxNetOpen periods and no further, the state stays bounded, and a close
// still ends.
func TestNetUnackedStops(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	s := l.stA.Pays
	mk := func(p uint64, self bool) *netRec {
		return &netRec{Period: p, Pos: int64(p), PaidPos: int64(p), Payer: "a", Self: self, Sat: 1, State: netSettled, Txid: chainhash.HashH([]byte(fmt.Sprint(p))).String()}
	}
	s.mu.Lock()
	for p := uint64(1); p <= maxNetOpen; p++ {
		s.netPutLocked(mk(p, true))
	}
	kept := len(s.snap.NetDone)
	s.mu.Unlock()
	if kept != maxNetOpen {
		t.Fatalf("%d of %d unacknowledged periods kept", kept, maxNetOpen)
	}
	// From here on this station owes 10,000 sat more every period.
	l.stA.Pays.netReconciled = func(n uint64) (uint64, [32]byte, [32]byte, bool) {
		return n * 10_000, [32]byte{}, [32]byte{}, true
	}
	l.stA.Paid.netReconciled = func(uint64) (uint64, [32]byte, [32]byte, bool) {
		return 0, [32]byte{}, [32]byte{}, true
	}
	l.stA.record()
	if next, _, _ := s.netNextLocked(); next != maxNetOpen+1 {
		t.Fatalf("recorded through %d with nothing acknowledged", next-1)
	}
	// One acknowledgment makes room for one period.
	id, _ := chainhash.NewHashFromHex(s.snap.NetDone[0].Txid)
	body, err := (&channel.NetAck{Period: 1, Txid: *id}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.onNetAckLocked(body)
	s.mu.Unlock()
	l.stA.record()
	if next, _, _ := s.netNextLocked(); next != maxNetOpen+2 {
		t.Fatalf("recorded through %d after one acknowledgment, want %d", next-1, maxNetOpen+1)
	}
	// Past the hard bound the oldest unacknowledged goes, said.
	s.mu.Lock()
	from := s.snap.NetBase.Period + 1
	for p := from; p < from+maxNetUnacked; p++ {
		s.netPutLocked(mk(p, true))
	}
	kept, said := s.netUnackedLocked(), countEventsLocked(s, "net_unacked_dropped", "")
	s.mu.Unlock()
	if kept > maxNetUnacked || said == 0 {
		t.Fatalf("%d unacknowledged periods kept (%d drops said)", kept, said)
	}
}

// TestNetNotHeldNeverRepays: a peer that answers a proof with not_held,
// paid_by_this_try or try_credited holds the period as final: the payment
// is not sent again, and never paid a second time.
func TestNetNotHeldNeverRepays(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{channel.NetNotHeld, channel.NetPaidByThisTry, channel.NetTryCredited} {
		l := newNetLink(t, nil)
		w := &coinCounter{Wallet: l.ab.payer.cfg.Wallet}
		l.ab.payer.cfg.Wallet = w
		s := l.stA.Pays
		s.mu.Lock()
		s.cfg.Policy.MineOnBroadcast = false
		s.mu.Unlock()
		l.next(900_000, 300_000)
		l.mine(1)
		l.stA.pay(l.ctx) // mined, not final, its proof on the way
		v := l.view(l.stA, 1)
		if v.State != netMined {
			t.Fatalf("%s: period 1 is %s", reason, v.State)
		}
		id, _ := chainhash.NewHashFromHex(v.Txid)
		body, err := (&channel.NetRefused{Period: 1, Txid: *id, Reason: reason}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		s.onNetRefusedLocked(body)
		s.mu.Unlock()
		for i := 0; i < 5; i++ {
			l.stA.pay(l.ctx)
		}
		if v := l.view(l.stA, 1); w.n != 1 || v.Txid != id.String() || !v.Acked || v.Try != 1 {
			t.Fatalf("%s: %d coins, period 1 %+v", reason, w.n, v)
		}
	}
}

// TestNetLateAckFromSettled: the peer sends again a proof whose period has
// left NetDone here (the acknowledgment was lost): it is acknowledged, not
// refused.
func TestNetLateAckFromSettled(t *testing.T) {
	t.Parallel()
	l := newNetLink(t, nil)
	l.next(900_000, 300_000)
	v := l.view(l.stA, 1)
	beef, err := l.stA.Pays.cfg.Chain.AtomicBEEF(l.ctx, l.txid(v.Txid))
	if err != nil {
		t.Fatal(err)
	}
	b := l.stB.Pays
	b.mu.Lock()
	b.snap.NetDone = nil
	b.mu.Unlock()
	var got []string
	q := l.stB.Paid
	q.mu.Lock()
	q.sendTap = func(typ string, _ []byte) bool { got = append(got, typ); return true }
	q.mu.Unlock()
	body, err := (&channel.NetSettlement{Period: 1, Beef: beef}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	q.onNetSettlementLocked(body)
	q.mu.Unlock()
	l.stB.receive(l.ctx)
	if len(got) != 1 || got[0] != channel.TypeNetAck {
		t.Fatalf("answered %v", got)
	}
}

func (l *netLink) txid(s string) chainhash.Hash {
	id, err := chainhash.NewHashFromHex(s)
	if err != nil {
		l.t.Fatal(err)
	}
	return *id
}

// TestPrepayOutageRecovers: a prepay channel whose lane is down for many
// periods reconciles every one once it is back, and the gate is funded.
func TestPrepayOutageRecovers(t *testing.T) {
	t.Parallel()
	for _, n := range []uint64{10, 2*maxPeerAhead + 12, 300} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			if n > 10 {
				sizeTest(t)
			}
			t.Parallel()
			r := newRig(t, nil)
			r.start()
			r.period(1, 2_000_000, 10_000)
			r.link.Close()
			for p := uint64(2); p <= n+1; p++ {
				r.meterOn(p, 20_000)
				r.at(p)
				r.sv.Step(r.ctx)
				r.payer.Step(r.ctx)
			}
			var err error
			if r.link, err = r.payer.Connect(r.ctx, r.sv.Addr()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(r.link.Close)
			for i := 0; i < 12 && (r.payer.Info().Reconciled < n+1 || r.payee().Info().Reconciled < n+1); i++ {
				r.step()
			}
			r.step()
			pi, qi := r.payer.Info(), r.payee().Info()
			if pi.Reconciled != n+1 || qi.Reconciled != n+1 || qi.Gate.State != enforce.StateFunded || pi.BestCum != qi.BestCum || qi.BestCum < qi.Floor {
				t.Fatalf("payer %d, payee %d of %d; paid %d and %d of %d; gate %+v", pi.Reconciled, qi.Reconciled, n+1, pi.BestCum, qi.BestCum, qi.Floor, qi.Gate)
			}
		})
	}
}
