package station

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
)

// The subject owners document: which payer identity may name which
// subjects in a proposal. The operator's own records (a broker, a portal)
// write it; bflow-payee reads it from a file or an https service
// (-subject-owners).
const (
	// OwnersVersion is the document's v.
	OwnersVersion = 1
	// MaxOwnersBytes bounds the document.
	MaxOwnersBytes = 16 << 20
	// MaxOwnersMembers bounds its members and list entries together.
	MaxOwnersMembers = 1 << 20
	// RefuseSubjectNotOwned is the CONTRACT_REJECT reason for a proposal
	// that names a subject its payer does not own in the owners table.
	RefuseSubjectNotOwned = "subject_not_owned"
	// DefaultOwnersRefresh is how often an https source is fetched again.
	DefaultOwnersRefresh = time.Minute
	// ownersFetchTimeout bounds one fetch from an https source.
	ownersFetchTimeout = 10 * time.Second
)

// ErrOwners marks an owners document or source bflow refuses.
var ErrOwners = errors.New("subject owners")

var ownersLimits = canon.Limits{MaxBytes: MaxOwnersBytes, MaxDepth: canon.DefaultDepth, MaxMembers: MaxOwnersMembers}

// ownersDoc is the document: {"v":1,"owners":{"<payer key>":["<subject>",...]}}.
type ownersDoc struct {
	Owners map[string][]string `json:"owners"`
	V      uint64              `json:"v"`
}

// ParseOwners reads an owners document, canonical or plain JSON. It refuses
// duplicate keys at any level, unknown members, a version other than 1, a
// payer key that does not pass the strict key gate (33-byte compressed,
// lowercase hex), an empty or duplicate subject list entry, and a subject
// that is not 1 to 128 bytes of printable ASCII without spaces. It returns
// the table: payer key hex to its set of subjects.
func ParseOwners(b []byte) (map[string]map[string]struct{}, error) {
	cb, err := canon.Canonicalize(b, ownersLimits)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrOwners, err)
	}
	var d ownersDoc
	if err := canon.Unmarshal(cb, ownersLimits, &d); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrOwners, err)
	}
	if d.V != OwnersVersion {
		return nil, fmt.Errorf("%w: v %d, want %d", ErrOwners, d.V, OwnersVersion)
	}
	if d.Owners == nil {
		return nil, fmt.Errorf("%w: no owners member", ErrOwners)
	}
	t := make(map[string]map[string]struct{}, len(d.Owners))
	for k, subs := range d.Owners {
		if _, err := keys.ParsePubKeyHex(k); err != nil {
			return nil, fmt.Errorf("%w: payer %q: %v", ErrOwners, k, err)
		}
		set := make(map[string]struct{}, len(subs))
		for _, s := range subs {
			if err := ownerSubject(s); err != nil {
				return nil, fmt.Errorf("%w: payer %.16s: subject %q: %v", ErrOwners, k, s, err)
			}
			if _, dup := set[s]; dup {
				return nil, fmt.Errorf("%w: payer %.16s: subject %q listed twice", ErrOwners, k, s)
			}
			set[s] = struct{}{}
		}
		t[k] = set
	}
	return t, nil
}

// ownerSubject is the contract's subject rule without the schema: 1 to
// MaxSubjectLen bytes of printable ASCII without spaces.
func ownerSubject(s string) error {
	if len(s) == 0 || len(s) > contract.MaxSubjectLen {
		return fmt.Errorf("length %d, want 1 to %d", len(s), contract.MaxSubjectLen)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return fmt.Errorf("byte 0x%02x at %d is not printable ASCII", s[i], i)
		}
	}
	return nil
}

// Owners is a subject owners table read from a file or an https source.
// Lookups read the last good table; Reload replaces it atomically, and a
// reload that fails keeps the last good table. A file source is also
// reloaded on a lookup when its modification time or size changed.
type Owners struct {
	src    string
	url    *url.URL
	token  string
	client *http.Client

	table atomic.Pointer[map[string]map[string]struct{}]

	mu    sync.Mutex // serializes reloads
	mtime time.Time
	size  int64
	// Note, when set, is told of every reload and every failed one.
	Note func(format string, a ...any)
}

// OpenOwners reads the owners document at src once: a file path, or an
// https URL (plain http on a loopback address only). An https source takes
// a bearer token from BFLOW_OWNERS_TOKEN and a client certificate from
// BFLOW_OWNERS_CERT, BFLOW_OWNERS_KEY and BFLOW_OWNERS_CA. The first read
// must succeed.
func OpenOwners(ctx context.Context, src string) (*Owners, error) {
	o := &Owners{src: src}
	if strings.HasPrefix(src, "https://") || strings.HasPrefix(src, "http://") {
		u, err := checkOwnersURL(src)
		if err != nil {
			return nil, err
		}
		cl, err := tlsClient("BFLOW_OWNERS", ownersFetchTimeout)
		if err != nil {
			return nil, err
		}
		if cl == nil {
			cl = &http.Client{Timeout: ownersFetchTimeout}
		}
		o.url, o.client, o.token = u, cl, os.Getenv("BFLOW_OWNERS_TOKEN")
	}
	if err := o.Reload(ctx); err != nil {
		return nil, err
	}
	return o, nil
}

// Remote reports whether the source is a URL (fetched on Reload only).
func (o *Owners) Remote() bool { return o.url != nil }

// checkOwnersURL allows plain http on loopback or https anywhere, with no
// credentials or query in the URL.
func checkOwnersURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: url: %v", ErrOwners, err)
	}
	if u.User != nil || u.RawQuery != "" || u.Host == "" {
		return nil, fmt.Errorf("%w: url %q carries credentials or a query, or has no host", ErrOwners, raw)
	}
	if u.Scheme == "http" {
		if ip := net.ParseIP(u.Hostname()); ip == nil || !ip.IsLoopback() {
			return nil, fmt.Errorf("%w: plain http host %q is not a loopback address (use https)", ErrOwners, u.Hostname())
		}
	}
	return u, nil
}

// Reload reads the source again and swaps the table in. On error the last
// good table stays.
func (o *Owners) Reload(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.reloadLocked(ctx, true)
}

func (o *Owners) reloadLocked(ctx context.Context, force bool) error {
	var b []byte
	var mtime time.Time
	var size int64
	var err error
	if o.url != nil {
		b, err = o.fetch(ctx)
	} else {
		var fi os.FileInfo
		if fi, err = os.Stat(o.src); err == nil {
			mtime, size = fi.ModTime(), fi.Size()
			if !force && mtime.Equal(o.mtime) && size == o.size {
				return nil
			}
			b, err = readSmall(o.src, MaxOwnersBytes)
		}
	}
	var t map[string]map[string]struct{}
	if err == nil {
		t, err = ParseOwners(b)
	}
	if err != nil {
		if o.url == nil {
			// Not retried on every lookup until the file changes again.
			o.mtime, o.size = mtime, size
		}
		if !errors.Is(err, ErrOwners) {
			err = fmt.Errorf("%w: %v", ErrOwners, err)
		}
		err = fmt.Errorf("%s: %w", o.src, err)
		o.note("subject owners: reload failed, keeping the last good table: %v", err)
		return err
	}
	o.mtime, o.size = mtime, size
	o.table.Store(&t)
	o.note("subject owners: loaded %s (%d payer keys)", o.src, len(t))
	return nil
}

func (o *Owners) note(format string, a ...any) {
	if o.Note != nil {
		o.Note(format, a...)
	}
}

func (o *Owners) fetch(ctx context.Context) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, ownersFetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, o.url.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if o.token != "" {
		req.Header.Set("Authorization", "Bearer "+o.token)
	}
	resp, err := o.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, MaxOwnersBytes+1))
	if err != nil {
		return nil, err
	}
	if len(b) > MaxOwnersBytes {
		return nil, fmt.Errorf("body over %d bytes", MaxOwnersBytes)
	}
	return b, nil
}

// Owns reports whether payer (key hex) may name subject. A file source
// whose modification time or size changed is reloaded first.
func (o *Owners) Owns(payer, subject string) bool {
	if o.url == nil {
		o.mu.Lock()
		_ = o.reloadLocked(context.Background(), false)
		o.mu.Unlock()
	}
	t := o.table.Load()
	if t == nil {
		return false
	}
	_, ok := (*t)[payer][subject]
	return ok
}

// Allowed is Policy.SubjectAllowed over the table.
func (o *Owners) Allowed(c *contract.Contract, subject string) bool {
	return o.Owns(c.Parties.Payer.IdentityKey, subject)
}
