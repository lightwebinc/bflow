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
	Period  uint64 // a net token's period
}

// NetTokenKey is the token key id of a net-settle payer half's period
// paid by the peer, and the peer's identity key: what bflow-sweep -periods
// tries against a transaction named by id when the state file no longer
// lists the period.
func NetTokenKey(path string, period uint64) (keyID, payer string, err error) {
	sf, err := readState(path)
	if err != nil {
		return "", "", err
	}
	c, err := contract.Decode(sf.Contract)
	if err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrState, err)
	}
	if contract.Role(sf.Role) != contract.RolePayer || sf.Snap.NetPaid == "" {
		return "", "", fmt.Errorf("%w: %s is not a paired net-settle payer half", ErrState, path)
	}
	paid, err := keys.ParseChannelID(sf.Snap.NetPaid)
	if err != nil {
		return "", "", fmt.Errorf("%w: net_paid: %v", ErrState, err)
	}
	return keys.NetKeyID(paid, period), c.Parties.Payee.IdentityKey, nil
}

// Tokens lists the commitment tokens a station's state file records as paid
// to it, without restoring the file: a payee's settlements (each commitment,
// re-anchor and the close), and a net-settle payer half's final periods the
// peer paid (net payments to this station, under the paired paid half's
// channel id), including those kept past the recent final periods
// (net_tokens, up to maxNetTokens).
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
		add := func(period uint64, txid string, sat uint64) {
			out = append(out, TokenRef{Channel: ch.String(), Txid: txid, Payer: c.Parties.Payee.IdentityKey, Sat: sat, Kind: "net",
				KeyID: keys.NetKeyID(paid, period), Period: period})
		}
		for _, t := range sf.Snap.NetTokens {
			add(t.Period, t.Txid, t.Sat)
		}
		for _, r := range sf.Snap.NetDone {
			if r.tokenToSelf() {
				add(r.Period, r.Txid, r.Sat)
			}
		}
	}
	return out, nil
}
