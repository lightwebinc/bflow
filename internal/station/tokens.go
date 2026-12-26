package station

import (
	"fmt"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
)

// TokenRef is a settlement commitment token a state file records as paid to
// this station: output 0 of Txid, locked to the station's key derived under
// KeyID with Payer (the paying party's identity key) as counterparty. It
// names the token only; the sweeper checks the lock before it spends.
type TokenRef struct {
	Channel string // the channel the state file is of
	Txid    string
	KeyID   string
	Payer   string // the counterparty's identity key, hex
	Sat     uint64 // the value on file (the chain's output is what is spent)
	Kind    string // "settlement", "close" or "net"
}

// Tokens lists the commitment tokens a station's state file records as paid
// to it, without restoring the file: a payee's settlements (each commitment,
// re-anchor and the close), and a net-settle payer half's final periods the
// peer paid (net payments to this station, under the paired paid half's
// channel id). A net period leaves the file once more than maxNetDone later
// periods are final, so a sweeper reads a payer half at least that often.
func Tokens(path string) ([]TokenRef, error) {
	sf, err := readState(path)
	if err != nil {
		return nil, err
	}
	c, err := contract.Decode(sf.Contract)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrState, err)
	}
	ch, err := c.Channel()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrState, err)
	}
	var out []TokenRef
	switch contract.Role(sf.Role) {
	case contract.RolePayee:
		for _, st := range sf.Snap.Settlements {
			if st.Txid == "" || st.Out0Sat == 0 {
				continue
			}
			r := TokenRef{Channel: ch.String(), Txid: st.Txid, Payer: c.Parties.Payer.IdentityKey, Sat: st.Out0Sat, Kind: "settlement",
				KeyID: keys.SettlementKeyID(ch, st.Seq)}
			if st.Seq == settle.SeqClose {
				r.KeyID, r.Kind = keys.CloseKeyID(ch), "close"
			}
			out = append(out, r)
		}
	case contract.RolePayer:
		if sf.Snap.NetPaid == "" {
			break
		}
		paid, err := keys.ParseChannelID(sf.Snap.NetPaid)
		if err != nil {
			return nil, fmt.Errorf("%w: net_paid: %v", ErrState, err)
		}
		for _, r := range sf.Snap.NetDone {
			if r == nil || r.Self || r.Payer == "none" || r.State != netSettled || r.Txid == "" || r.Sat == 0 {
				continue
			}
			out = append(out, TokenRef{Channel: ch.String(), Txid: r.Txid, Payer: c.Parties.Payee.IdentityKey, Sat: r.Sat, Kind: "net",
				KeyID: keys.NetKeyID(paid, r.Period)})
		}
	}
	return out, nil
}
