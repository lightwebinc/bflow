package seam

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/leaf"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/settle"
	"github.com/lightwebinc/bflow/internal/station"
	"github.com/lightwebinc/bflow/internal/summary"
)

// listenerUsageWire mirrors, field for field and tag for tag, the 1BSV
// listener's usage record (usageWire in its metering/shipper.go): the record
// its shipper POSTs to /v1/ingest/usage and the operator's usage aggregator
// journals. TestListenerShapeUnchanged checks this copy against the
// listener's source when that checkout is present.
type listenerUsageWire struct {
	ConsumerID          string                         `json:"consumer_id"`
	CustomerID          string                         `json:"customer_id,omitempty"`
	EdgeID              string                         `json:"edge_id,omitempty"`
	Bytes               uint64                         `json:"bytes"`
	Packets             uint64                         `json:"packets"`
	Txs                 uint64                         `json:"txs"`
	BytesTotal          uint64                         `json:"bytes_total"`
	PacketsTotal        uint64                         `json:"packets_total"`
	TxsTotal            uint64                         `json:"txs_total"`
	IngressBytes        uint64                         `json:"ingress_bytes,omitempty"`
	IngressPackets      uint64                         `json:"ingress_packets,omitempty"`
	IngressTxs          uint64                         `json:"ingress_txs,omitempty"`
	IngressBytesTotal   uint64                         `json:"ingress_bytes_total,omitempty"`
	IngressPacketsTotal uint64                         `json:"ingress_packets_total,omitempty"`
	IngressTxsTotal     uint64                         `json:"ingress_txs_total,omitempty"`
	Epoch               int64                          `json:"epoch,omitempty"`
	RecordID            string                         `json:"record_id,omitempty"`
	PeriodStart         string                         `json:"period_start,omitempty"`
	PeriodEnd           string                         `json:"period_end,omitempty"`
	Classes             map[string]listenerClassVolume `json:"classes,omitempty"`
	ChannelID           string                         `json:"channel_id,omitempty"`
	Fresh               bool                           `json:"fresh,omitempty"`
}

// listenerClassVolume mirrors ClassVolume in the listener's
// metering/usage.go.
type listenerClassVolume struct {
	Bytes   uint64 `json:"bytes"`
	Packets uint64 `json:"packets"`
	Txs     uint64 `json:"txs"`
}

// listenerRecordID and listenerRFC3339 are the shipper's recordID and
// rfc3339.
func listenerRecordID(edge, consumer string, periodEnd time.Time) string {
	return fmt.Sprintf("%s/%s/%d", edge, consumer, periodEnd.UTC().UnixNano())
}

func listenerRFC3339(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// listenerDir is the 1BSV listener's source checkout, beside this
// repository unless BFLOW_LISTENER_DIR says otherwise.
func listenerDir() string {
	if d := os.Getenv("BFLOW_LISTENER_DIR"); d != "" {
		return d
	}
	return filepath.Join("..", "..", "..", "shard-listener-1bsv")
}

// structTags parses a Go file and returns name:tag for each field of the
// named struct type, in order.
func structTags(t *testing.T, path, typeName string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	ast.Inspect(f, func(n ast.Node) bool {
		ts, ok := n.(*ast.TypeSpec)
		if !ok || ts.Name.Name != typeName {
			return true
		}
		st, ok := ts.Type.(*ast.StructType)
		if !ok {
			t.Fatalf("%s is not a struct", typeName)
		}
		for _, fl := range st.Fields.List {
			tag := ""
			if fl.Tag != nil {
				tag, _ = strconv.Unquote(fl.Tag.Value)
			}
			for _, nm := range fl.Names {
				out = append(out, nm.Name+" "+reflect.StructTag(tag).Get("json"))
			}
		}
		return false
	})
	if len(out) == 0 {
		t.Fatalf("%s: no struct %s", path, typeName)
	}
	return out
}

func reflectTags(v any) []string {
	var out []string
	rt := reflect.TypeOf(v)
	for i := 0; i < rt.NumField(); i++ {
		out = append(out, rt.Field(i).Name+" "+rt.Field(i).Tag.Get("json"))
	}
	return out
}

// TestListenerShapeUnchanged checks the mirror against the listener's
// source (skipped when the checkout is absent), and that bflow's own
// meter.UsageWire reads every member the listener writes under the same
// JSON name.
func TestListenerShapeUnchanged(t *testing.T) {
	mine := reflectTags(listenerUsageWire{})
	meterTags := map[string]bool{}
	for _, s := range reflectTags(meter.UsageWire{}) {
		meterTags[s] = true
	}
	for _, s := range mine {
		if !meterTags[s] {
			t.Errorf("meter.UsageWire lacks the listener member %q", s)
		}
	}
	dir := listenerDir()
	shipper := filepath.Join(dir, "metering", "shipper.go")
	if _, err := os.Stat(shipper); err != nil {
		t.Skipf("no 1BSV listener checkout at %s (set BFLOW_LISTENER_DIR): %v", dir, err)
	}
	got := structTags(t, shipper, "usageWire")
	// The listener's Classes is map[string]ClassVolume: compare names and
	// tags, the value type is compared below.
	if fmt.Sprint(got) != fmt.Sprint(mine) {
		t.Fatalf("usageWire changed in the listener:\n listener %v\n mirror   %v", got, mine)
	}
	if cv := structTags(t, filepath.Join(dir, "metering", "usage.go"), "ClassVolume"); fmt.Sprint(cv) != fmt.Sprint(reflectTags(listenerClassVolume{})) {
		t.Fatalf("ClassVolume changed in the listener: %v", cv)
	}
}

// TestBoundModeListenerRecords is the 1BSV bound-mode proof: the listener's
// records, marshalled exactly as its shipper marshals them, feed the
// UsageRecord meter adapter on both sides of a usage-v1 channel through
// reconciled periods, the payee settles a commitment on the lab chain, and an
// auditor holding only the chain and one proof verifies a listener leaf
// against the on-chain usage root. Nothing in the listener changes.
func TestBoundModeListenerRecords(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const (
		consumer = "cu_seam00000001"
		customer = "cust_lab"
		edge     = "lab-edge-1"
		epoch    = 1790553000
	)
	start, _ := canon.ParseTime("2026-09-28T00:00:00Z")
	clock := &vclock{t: start}
	c := summary.ExampleContract("seam 1bsv", contract.SchemaUsageV1, []string{consumer}, []string{contract.DirEgress, contract.DirIngress})
	ch, err := keys.NewChannelID()
	if err != nil {
		t.Fatal(err)
	}
	c.ChannelID = ch.String()
	grace := 2 * time.Second
	r := newRig(t, ctx, clock.Now, c, keys.LabDeriver("payer"), grace, enforce.Throttle{BytesPerSecond: 8_333, PacketsPerSecond: 10}, nil)
	if err := r.quiesce(); err != nil {
		t.Fatal(err)
	}
	r.stepAll()
	if pi := r.payer.Info(); pi.Status != station.StatusAccepted || pi.ActiveLeg != 1 {
		t.Fatalf("channel not open: %+v", pi)
	}

	// One listener meter per side; the payer's is the consumer's own count
	// in the same record shape (the consumer-side meter is its business).
	type totals struct{ bytes, packets, txs, inBytes uint64 }
	var payeeTot, payerTot totals
	record := func(n uint64, tot *totals, tx, blk uint64) []byte {
		ps, pe, err := summary.PeriodBounds(c, n)
		if err != nil {
			t.Fatal(err)
		}
		cl := map[string]listenerClassVolume{
			"tx":    {Bytes: tx, Packets: tx / 1000, Txs: tx / 400},
			"block": {Bytes: blk, Packets: blk / 1000, Txs: 1},
		}
		w := listenerUsageWire{ConsumerID: consumer, CustomerID: customer, EdgeID: edge, Epoch: epoch,
			RecordID: listenerRecordID(edge, consumer, pe), PeriodStart: listenerRFC3339(ps), PeriodEnd: listenerRFC3339(pe), Classes: cl}
		for _, v := range cl {
			w.Bytes += v.Bytes
			w.Packets += v.Packets
			w.Txs += v.Txs
		}
		tot.bytes += w.Bytes
		tot.packets += w.Packets
		tot.txs += w.Txs
		tot.inBytes += 20_000
		w.BytesTotal, w.PacketsTotal, w.TxsTotal = tot.bytes, tot.packets, tot.txs
		w.IngressBytes, w.IngressBytesTotal, w.IngressPackets, w.IngressPacketsTotal = 20_000, tot.inBytes, 20, tot.inBytes/1000
		b, err := json.Marshal(w) // exactly as the shipper marshals it
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	feed := func(st *station.Station, line []byte) {
		t.Helper()
		a := meter.NewUsageRecordLines(bytes.NewReader(append(line, '\n')), meter.UsageRecordConfig{Contract: c})
		n, err := station.Feed(ctx, a, func(rd meter.Reading) error { _, err := st.Ingest(rd); return err })
		if err != nil || n != 1 || a.Refused != 0 {
			t.Fatalf("adapter: %d readings, refused %d: %v", n, a.Refused, err)
		}
	}

	var settled *station.Settlement
	var lines = map[uint64][]byte{}
	for n := uint64(1); n <= 10 && settled == nil; n++ {
		tx, blk := uint64(1_200_000+n*1_000), uint64(600_000)
		lines[n] = record(n, &payeeTot, tx, blk)
		feed(r.payeeStation(), lines[n])
		feed(r.payer, record(n, &payerTot, tx, blk))
		_, end, _ := summary.PeriodBounds(c, n)
		clock.Set(end.Add(grace + time.Second))
		r.stepAll()
		pi, qi := r.payer.Info(), r.payeeStation().Info()
		if pi.Reconciled != n || qi.Reconciled != n {
			t.Fatalf("period %d: reconciled payer %d payee %d", n, pi.Reconciled, qi.Reconciled)
		}
		ph, _ := r.payer.Reconciled(n)
		qh, _ := r.payeeStation().Reconciled(n)
		if ph != qh {
			t.Fatalf("period %d: summaries differ", n)
		}
		if qi.Gate == nil || qi.Gate.Action != enforce.ActionFunded {
			t.Fatalf("period %d: gate %+v", n, qi.Gate)
		}
		for i := range qi.Settlements {
			if s := qi.Settlements[i]; s.Period > 0 && s.Seq != settle.SeqClose {
				settled = &s
				break
			}
		}
	}
	if settled == nil {
		t.Fatal("no periodic settlement over a reconciled period in 10 periods")
	}

	// The auditor: SPV to depth against the lab chain's headers, the MCH
	// payload from output 1, and one listener leaf proven against the
	// on-chain usage root alone.
	txid, err := chainhash.NewHashFromHex(settled.Txid)
	if err != nil {
		t.Fatal(err)
	}
	beef, err := r.client.AtomicBEEF(ctx, *txid)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := settle.VerifyAtomicBEEF(ctx, beef, txid, r.client, uint32(c.Settlement.ConfirmationDepth))
	if err != nil {
		t.Fatal(err)
	}
	_, p, err := settle.DecodeTokenLock(*proof.Tx.Outputs[0].LockingScript)
	if err != nil {
		t.Fatal(err)
	}
	chash, _ := r.payer.Contract().Hash()
	if p.ContractHash != chash || p.Seq != settled.Seq || hex.EncodeToString(p.SummaryHash[:]) != settled.SummaryHash {
		t.Fatalf("payload %+v, settlement %+v", p, settled)
	}
	lp, err := r.payeeStation().Prove(settled.Period, leaf.DirEgress)
	if err != nil {
		t.Fatal(err)
	}
	pb, err := lp.Proof.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := leaf.DecodeProof(pb)
	if err != nil {
		t.Fatal(err)
	}
	l, err := got.Verify(p.UsageRoot, contract.SchemaUsageV1)
	if err != nil {
		t.Fatal(err)
	}
	u, ok := l.(leaf.UsageV1)
	if !ok {
		t.Fatalf("leaf %T", l)
	}
	// The proven leaf is the listener's own per-class volume for that
	// period: its consumer, its edge, one of its classes, its bytes.
	var w listenerUsageWire
	if err := json.Unmarshal(lines[settled.Period], &w); err != nil {
		t.Fatal(err)
	}
	cv, ok := w.Classes[u.Class]
	if u.ConsumerID != consumer || u.EdgeID != edge || u.Dir != leaf.DirEgress || !ok || u.Bytes != cv.Bytes || u.Txs != cv.Txs {
		t.Fatalf("proven leaf %+v, listener record classes %+v", u, w.Classes)
	}
	var paid bool
	for _, s := range r.payer.Info().Settlements {
		paid = paid || (s.Txid == settled.Txid && s.Verified)
	}
	if !paid {
		t.Fatal("the payer did not SPV-verify the settlement")
	}
	t.Logf("settled commitment seq %d over period %d (listener records, %d egress bytes so far), txid %s, proven leaf %s class %s %d bytes",
		settled.Seq, settled.Period, payeeTot.bytes, settled.Txid[:16], u.ConsumerID, u.Class, u.Bytes)
}
