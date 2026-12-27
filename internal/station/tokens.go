package station

import (
	"fmt"

	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/settle"
)

// TokenRef is a settlement commitment token a state file records as paid to
// this station: output Vout (0) of Txid, locked to the station's key derived
// under KeyID with Payer (the paying party's identity key) as counterparty.
// It names the token only; the sweeper checks the lock before it spends. A
// "credit" ref is the payee's change of a credit refund (R308), output 1, a
// plain P2PKH to its "<channel_id> credit <leg>" key.
type TokenRef struct {
	Channel string // the channel the state file is of
	Txid    string
	Vout    uint32
	KeyID   string
	Payer   string // the counterparty's identity key, hex
	Sat     uint64 // the value on file (the chain's output is what is spent)
	Kind    string // "settlement", "close", "credit" or "net"
	Period  uint64 // a net token's period
	// Held, when set, says why the token must not be swept yet: it holds
	// prepaid credit the payee still owes back (R308).
	Held string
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
// re-anchor and the close, a token holding credit owed back marked Held),
// the payee's change of its credit refunds, and a net-settle payer half's final periods the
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
		refunded := map[string]bool{}  // settlements whose token a credit refund or owed return spent
		spentCoin := map[string]bool{} // credit change ("txid:vout") an owed return spent
		// The latest leg a credit was reckoned on (returned in full, or
		// recorded as not sendable): it settled what the channel paid above
		// the floor in all, so no earlier token holds credit still owed
		// back. Credit still owed (OwedSat) reckons nothing: every token
		// above the floor, and the payee's credit change, is held while any
		// is owed (an owed return may spend them).
		var reckoned uint32
		owed := false
		for _, cr := range sf.Snap.Credits {
			if cr.OwedSat > 0 {
				owed = true
			} else {
				reckoned = max(reckoned, cr.Leg)
			}
			if cr.Txid != "" {
				for _, in := range cr.Inputs {
					refunded[in] = true
				}
			}
		}
		if owed {
			reckoned = 0
		}
		// A credit refund or owed return not yet on chain (or not yet
		// built) spends tokens: hold them all until it is.
		refunding := false
		for _, p := range sf.Snap.Unbroadcast {
			if (p.Refund != nil && !p.Refund.Sent) || p.CreditWait {
				refunding = true
			}
		}
		for _, o := range sf.Snap.Owed {
			if !o.Announced {
				refunding = true
				continue
			}
			for _, in := range o.Inputs {
				refunded[in] = true
			}
			for _, c := range o.Coins {
				spentCoin[c] = true
			}
		}
		for _, st := range sf.Snap.Settlements {
			if st.Txid == "" || st.Out0Sat == 0 {
				continue
			}
			r := TokenRef{Channel: ch.String(), Txid: st.Txid, Payer: c.Parties.Payer.IdentityKey, Sat: st.Out0Sat, Kind: "settlement",
				KeyID: keys.SettlementKeyID(ch, st.Seq)}
			if st.Seq == settle.SeqClose {
				r.KeyID, r.Kind = keys.CloseKeyID(ch), "close"
			}
			switch {
			case refunding:
				r.Held = "a credit refund or owed credit return that may spend it is not on chain yet"
			case owed && (st.Cumulative > sf.Snap.FloorSat || st.Seq == settle.SeqClose) && !refunded[st.Txid]:
				r.Held = "prepaid credit is still owed back to the payer and this token may hold it"
			case !sf.Snap.Closed && st.Seq != settle.SeqClose && st.Cumulative > sf.Snap.FloorSat && !refunded[st.Txid] && st.Leg > reckoned:
				// A roll settled above the settled floor: the credit it
				// carries is returned from this token at the close.
				r.Held = fmt.Sprintf("it carries prepaid credit above the settled floor (%d > %d) that the close returns", st.Cumulative, sf.Snap.FloorSat)
			}
			out = append(out, r)
		}
		change := func(txid, keyID string, sat uint64) {
			if spentCoin[txid+":1"] {
				return
			}
			r := TokenRef{Channel: ch.String(), Txid: txid, Vout: 1, Payer: c.Parties.Payer.IdentityKey, Sat: sat, Kind: "credit", KeyID: keyID}
			switch {
			case refunding:
				r.Held = "an owed credit return that may spend it is not on chain yet"
			case owed:
				r.Held = "prepaid credit is still owed back to the payer and an owed return may spend it"
			}
			out = append(out, r)
		}
		for _, cr := range sf.Snap.Credits {
			if cr.Sent && cr.Txid != "" && cr.ChangeSat > 0 {
				change(cr.Txid, keys.CreditKeyID(ch, cr.Leg), cr.ChangeSat)
			}
		}
		for _, o := range sf.Snap.Owed {
			if o.Announced && o.ChangeSat > 0 {
				change(o.Txid, keys.CreditOwedChangeKeyID(ch, o.Leg, o.N), o.ChangeSat)
			}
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
