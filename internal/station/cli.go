package station

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/lightwebinc/bflow/core/canon"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/meter"
	"github.com/lightwebinc/bflow/internal/summary"
)

// Helpers shared by the bflow-payer, bflow-payee and bflow-agent daemons.

// maxSmallFile bounds a key or schedule file read by a daemon.
const maxSmallFile = 64 << 10

// readSmall reads a file of at most max bytes, checking the size first.
func readSmall(path string, max int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if fi.Size() > max {
		return nil, fmt.Errorf("%s: %d bytes, bound %d", path, fi.Size(), max)
	}
	b, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, fmt.Errorf("%s: above %d bytes", path, max)
	}
	return b, nil
}

// LoadDeriver returns the daemon's identity: a 32-byte private key as
// lowercase hex in keyFile (refused when group or others may read or write
// it), or, for tests only, a deterministic lab key by label.
// Custody of real keys (hardware, the treasury, a BRC-100 wallet behind
// keys.Deriver) is an extension point.
func LoadDeriver(keyFile, labLabel string) (*keys.LocalDeriver, error) {
	switch {
	case keyFile != "" && labLabel != "":
		return nil, errors.New("give a key file or a lab key label, not both")
	case labLabel != "":
		return keys.LabDeriver(labLabel), nil
	case keyFile == "":
		return nil, errors.New("no identity key: -key-file or -lab-key")
	}
	fi, err := os.Stat(keyFile)
	if err != nil {
		return nil, err
	}
	if m := fi.Mode().Perm(); m&0o077 != 0 {
		return nil, fmt.Errorf("key file %s is open to group or others (mode %04o): chmod 600 it", keyFile, m)
	}
	b, err := readSmall(keyFile, 256)
	if err != nil {
		return nil, err
	}
	raw, err := canon.DecodeHex(strings.TrimSpace(string(b)), 32)
	if err != nil {
		return nil, fmt.Errorf("key file: %w", err)
	}
	priv, _ := ec.PrivateKeyFromBytes(raw)
	return keys.NewLocalDeriver(priv)
}

// LoadSchedules reads canonical bflow-rates-v1 schedule files (the lab
// stand-in for the rating catalog's snapshot). With none, it holds the
// example schedule.
func LoadSchedules(paths []string) (map[string]*summary.Schedule, error) {
	out := map[string]*summary.Schedule{}
	if len(paths) == 0 {
		ex := summary.ExampleSchedule()
		ref, err := ex.Ref()
		if err != nil {
			return nil, err
		}
		out[ref] = ex
		return out, nil
	}
	for _, p := range paths {
		b, err := readSmall(p, int64(summary.ScheduleLimits.MaxBytes))
		if err != nil {
			return nil, err
		}
		sc, err := summary.DecodeSchedule([]byte(strings.TrimSpace(string(b))))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		ref, err := sc.Ref()
		if err != nil {
			return nil, err
		}
		out[ref] = sc
	}
	return out, nil
}

// LoadContract reads a canonical contract file. A channel_id of 64 zeros is
// replaced by a fresh random id (the proposer draws it).
func LoadContract(path string) (*contract.Contract, error) {
	b, err := readSmall(path, int64(contract.Limits.MaxBytes))
	if err != nil {
		return nil, err
	}
	b = []byte(strings.TrimSpace(string(b)))
	c, err := contract.Decode(b)
	if err != nil {
		return nil, err
	}
	if c.ChannelID == strings.Repeat("0", 64) {
		ch, err := keys.NewChannelID()
		if err != nil {
			return nil, err
		}
		c.ChannelID = ch.String()
	}
	return c, c.Validate()
}

// StopWait is how long a stopping daemon waits for what its wallets answer
// to a payment they were asked for. The calls end with the daemon, so a
// payment that was not answered is on file as held.
const StopWait = 2 * time.Second

// Strings is a repeatable flag.
type Strings []string

func (s *Strings) String() string     { return strings.Join(*s, ",") }
func (s *Strings) Set(v string) error { *s = append(*s, v); return nil }

// MeterSpec builds a meter adapter for contract c from a flag value:
//
//	none                                  no meter (a payer that only pays)
//	usagerecord:<file>[:<edge_id>]        recorded 1BSV listener records, one JSON per line, or a live named pipe of them
//	usage-tee:<url>[:<edge_id>]           the site aggregator's live read-only usage tee (GET /v1/usage/tee);
//	                                      bearer token from BFLOW_TEE_TOKEN; https takes a client certificate
//	                                      from BFLOW_TEE_CERT, BFLOW_TEE_KEY and BFLOW_TEE_CA (the mTLS seam)
//	bgw-tap:<url>                         the bgateway router's bflow tap over loopback
//	flow5-tap:<url>                       a bgateway site gateway's link meter over loopback (flow5-v1)
//	flow5:<link>:<seed>[:<scale_bp>]      synthetic flow5-v1 readings, one period per contract period
//
// now is the daemon's clock, for the synthetic source and a tee's alarm. With an error the
// adapter is nil.
func MeterSpec(spec string, c *contract.Contract, now func() time.Time) (meter.Adapter, error) {
	if err := meterSchema(spec, c); err != nil {
		return nil, err
	}
	a, err := meterSpec(spec, c, now)
	if err != nil {
		return nil, err // never the nil pointer a constructor returned, which is not a nil Adapter
	}
	return a, nil
}

// RefuseNoMeter is the CONTRACT_REJECT reason of a payee whose configured
// meter cannot serve the contract.
const RefuseNoMeter = "contract_not_metered"

// MeterServes reports why the meter spec names cannot serve contract c, nil
// when it can: a payee accepts no contract it would never count. No meter
// at all ("" or none) serves any.
func MeterServes(spec string, c *contract.Contract) error {
	if kind, _, _ := strings.Cut(spec, ":"); kind == "usagerecord" {
		if err := meterSchema(spec, c); err != nil {
			return err
		}
		_, rest, _ := strings.Cut(spec, ":")
		path, _, _ := strings.Cut(rest, ":")
		_, err := os.Stat(path) // not opened: it may be a pipe
		return err
	}
	_, err := MeterSpec(spec, c, time.Now)
	return err
}

// meterSchema refuses a contract whose leaf schema spec's meter does not
// read.
func meterSchema(spec string, c *contract.Contract) error {
	kind, _, _ := strings.Cut(spec, ":")
	want := ""
	switch kind {
	case "usagerecord", "usage-tee":
		want = contract.SchemaUsageV1
	case "bgw-tap":
		want = contract.SchemaBgwV1
	case "flow5-tap", "flow5":
		want = contract.SchemaFlow5V1
	}
	if want != "" && (c == nil || c.Arrangement.LeafSchema != want) {
		return fmt.Errorf("meter %s needs a %s contract", kind, want)
	}
	return nil
}

func meterSpec(spec string, c *contract.Contract, now func() time.Time) (meter.Adapter, error) {
	kind, rest, _ := strings.Cut(spec, ":")
	switch kind {
	case "", "none":
		return nil, nil
	case "usagerecord":
		path, edge, _ := strings.Cut(rest, ":")
		cfg := meter.UsageRecordConfig{Contract: c, EdgeID: edge}
		fi, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if fi.Mode()&os.ModeNamedPipe != 0 {
			return meter.OpenUsageRecordPipe(path, cfg)
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		return meter.NewUsageRecordLines(f, cfg), nil
	case "usage-tee":
		rawURL, edge, err := meter.ParseUsageTeeSpec(rest)
		if err != nil {
			return nil, err
		}
		cl, err := teeClient()
		if err != nil {
			return nil, err
		}
		return meter.NewUsageTee(meter.UsageTeeConfig{
			UsageRecordConfig: meter.UsageRecordConfig{Contract: c, EdgeID: edge},
			URL:               rawURL, Token: os.Getenv("BFLOW_TEE_TOKEN"), Client: cl, Now: now,
		})
	case "bgw-tap", "flow5-tap":
		return meter.NewBgwTapHTTP(meter.BgwTapConfig{Contract: c, URL: rest})
	case "flow5":
		parts := strings.Split(rest, ":")
		if len(parts) < 2 {
			return nil, fmt.Errorf("flow5 spec wants <link>:<seed>[:<scale_bp>]")
		}
		seed, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			return nil, err
		}
		var scale uint64
		if len(parts) > 2 {
			if scale, err = strconv.ParseUint(parts[2], 10, 64); err != nil {
				return nil, err
			}
		}
		syn, err := meter.NewFlow5Synth(meter.Flow5SynthConfig{Contract: c, Link: parts[0], Flows: 8, Seed: seed, BytesPerPeriod: 150_000, ScaleBp: scale, Epoch: 1})
		if err != nil {
			return nil, err
		}
		return &perPeriod{inner: syn, c: c, now: now}, nil
	}
	return nil, fmt.Errorf("unknown meter %q", kind)
}

// teeClient builds the usage tee's mTLS client from BFLOW_TEE_CERT,
// BFLOW_TEE_KEY and BFLOW_TEE_CA; none set is no client (plain loopback).
func teeClient() (*http.Client, error) {
	cl, err := tlsClient("BFLOW_TEE", meter.DefaultTapTimeout)
	if err != nil {
		return nil, fmt.Errorf("usage-tee: %w", err)
	}
	return cl, nil
}

// tlsClient builds an mTLS client from <prefix>_CERT, <prefix>_KEY and
// <prefix>_CA; none set is no client.
func tlsClient(prefix string, timeout time.Duration) (*http.Client, error) {
	cert, key, ca := os.Getenv(prefix+"_CERT"), os.Getenv(prefix+"_KEY"), os.Getenv(prefix+"_CA")
	if cert == "" && key == "" && ca == "" {
		return nil, nil
	}
	if cert == "" || key == "" || ca == "" {
		return nil, fmt.Errorf("%s_CERT, %s_KEY and %s_CA go together", prefix, prefix, prefix)
	}
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, err
	}
	pem, err := readSmall(ca, 1<<20)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("no certificate in %s_CA", prefix)
	}
	return &http.Client{Timeout: timeout, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{Certificates: []tls.Certificate{pair}, RootCAs: pool, MinVersion: tls.VersionTLS13},
	}}, nil
}

// perPeriod polls a synthetic one-period-per-poll source once per ended
// contract period.
type perPeriod struct {
	mu    sync.Mutex
	inner meter.Adapter
	c     *contract.Contract
	now   func() time.Time
	n     uint64
}

func (p *perPeriod) Poll(ctx context.Context) ([]meter.Reading, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []meter.Reading
	for {
		_, end, err := summary.PeriodBounds(p.c, p.n+1)
		if err != nil || p.now().Before(end) {
			return out, nil
		}
		rs, err := p.inner.Poll(ctx)
		if err != nil {
			return out, err
		}
		out = append(out, rs...)
		p.n++
	}
}

// Feed polls an adapter once and feeds every reading to ingest. io.EOF from
// a finished recorded source is not an error.
func Feed(ctx context.Context, a meter.Adapter, ingest func(meter.Reading) error) (int, error) {
	if a == nil {
		return 0, nil
	}
	rs, err := a.Poll(ctx)
	n := 0
	for _, r := range rs {
		if ingest(r) == nil {
			n++
		}
	}
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return n, err
}

// PayeeTeeClient builds the agent's client for the payee's tee at addr (a
// loopback host:port or http URL, or an https URL) from getenv:
// BFLOW_PAYEE_TEE_TOKEN is a bearer token; BFLOW_PAYEE_TEE_CA verifies an
// https tee (required for https); BFLOW_PAYEE_TEE_CERT and
// BFLOW_PAYEE_TEE_KEY, together, are the client certificate (mutual TLS).
// An https tee needs the certificate or the token or both.
func PayeeTeeClient(addr string, getenv func(string) string) (*TeeClient, error) {
	cert, key, ca := getenv("BFLOW_PAYEE_TEE_CERT"), getenv("BFLOW_PAYEE_TEE_KEY"), getenv("BFLOW_PAYEE_TEE_CA")
	cfg := TeeClientConfig{Addr: addr, Token: getenv("BFLOW_PAYEE_TEE_TOKEN")}
	if (cert == "") != (key == "") {
		return nil, fmt.Errorf("%w: BFLOW_PAYEE_TEE_CERT and BFLOW_PAYEE_TEE_KEY go together", ErrTeeAddr)
	}
	if cert != "" && ca == "" {
		return nil, fmt.Errorf("%w: BFLOW_PAYEE_TEE_CERT needs BFLOW_PAYEE_TEE_CA", ErrTeeAddr)
	}
	if ca != "" {
		pem, err := readSmall(ca, 1<<20)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%w: no certificate in BFLOW_PAYEE_TEE_CA", ErrTeeAddr)
		}
		cfg.TLS = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
		if cert != "" {
			pair, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				return nil, err
			}
			cfg.TLS.Certificates = []tls.Certificate{pair}
		}
	}
	return NewTeeClientConfig(cfg)
}
