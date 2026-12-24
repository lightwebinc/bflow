package summary

import (
	"crypto/sha256"
	"fmt"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
)

// ExampleContract is a LAB EXAMPLE version 3 contract for tests and lab
// fixtures (ExampleContractV4 is its version 4 form): the
// lab payer and payee keys, a 60-second period, 1 percent tolerance
// (100 bp), ExampleSchedule pinned, and every number a labeled example,
// never a commercial term. label seeds the channel id.
func ExampleContract(label, schema string, subjects, metered []string) *contract.Contract {
	ch := sha256.Sum256([]byte("bflow lab channel " + label))
	ref, err := ExampleSchedule().Ref()
	if err != nil {
		panic(err)
	}
	mode := contract.ModeBound
	if schema != contract.SchemaUsageV1 {
		mode = contract.ModeSovereign
	}
	billed := []string{metered[0]}
	return &contract.Contract{
		Version:   contract.Version3,
		ChannelID: fmt.Sprintf("%x", ch[:]),
		Arrangement: contract.Arrangement{
			Mode:              mode,
			Discipline:        contract.DisciplinePrepay,
			MeteredDirections: metered,
			BilledDirections:  billed,
			LeafSchema:        schema,
			Subjects:          subjects,
		},
		Parties: contract.Parties{
			Payer: contract.Party{IdentityKey: keys.PubKeyHex(keys.LabKey("payer").PubKey()), Role: "consumer"},
			Payee: contract.Party{IdentityKey: keys.PubKeyHex(keys.LabKey("payee").PubKey()), Role: "operator"},
		},
		Pricing: contract.Pricing{
			RateScheduleRef:      ref,
			MinimumSettlementSat: 546,
			Rounding:             contract.RoundingCeil,
		},
		Settlement: contract.Settlement{
			IntervalSec: 60, IntervalJitterPct: 20, LookaheadPeriods: 1, MaxUnsettledPeriods: 3,
			ConfirmationDepth: 1, ReconciliationToleranceBp: 100, PrepayCapSat: 10_000,
		},
		Enforcement:   contract.Enforcement{LapseAction: contract.LapseThrottle, DelinquencyAction: "suspend", DisputeWindowSec: 3600},
		Segments:      []contract.Segment{},
		EffectiveFrom: "2026-09-28T00:00:00Z",
		ExpiresAt:     "2026-10-28T00:00:00Z",
	}
}

// ExampleContractV4 is ExampleContract as a version 4 contract, holding a
// stale control input for one credit window (enforcement.stale_windows 1).
func ExampleContractV4(label, schema string, subjects, metered []string) *contract.Contract {
	c := ExampleContract(label, schema, subjects, metered)
	c.Version = contract.Version4
	c.Enforcement.StaleWindows = 1
	return c
}
