package station

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lightwebinc/bflow/internal/labchain"
)

// testPKI is a CA with a server certificate for 127.0.0.1 and a client
// certificate, written as PEM files.
type testPKI struct {
	pool                      *x509.CertPool
	server                    tls.Certificate
	caFile, certFile, keyFile string
	caCert                    *x509.Certificate
	caKey                     *ecdsa.PrivateKey
	dir                       string
}

func newTestPKI(t *testing.T, dir, name string) *testPKI {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name + " CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(der)
	p := &testPKI{pool: x509.NewCertPool(), caCert: caCert, caKey: caKey, dir: dir}
	p.pool.AddCert(caCert)
	p.caFile = p.write(t, name+"-ca.pem", "CERTIFICATE", der)
	p.server = p.issue(t, 2, x509.ExtKeyUsageServerAuth)
	client := p.issue(t, 3, x509.ExtKeyUsageClientAuth)
	p.certFile = p.write(t, name+"-client.pem", "CERTIFICATE", client.Certificate[0])
	kb, err := x509.MarshalECPrivateKey(client.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	p.keyFile = p.write(t, name+"-client.key", "EC PRIVATE KEY", kb)
	return p
}

func (p *testPKI) issue(t *testing.T, serial int64, use x509.ExtKeyUsage) tls.Certificate {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "tee"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{use},
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &k.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}
}

func (p *testPKI) write(t *testing.T, name, typ string, der []byte) string {
	t.Helper()
	path := filepath.Join(p.dir, name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// env is a getenv over a map.
func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

// mtlsTee serves h under /edge over TLS 1.3, requiring a client
// certificate from pki's CA and, when token is set, that bearer token.
func mtlsTee(t *testing.T, pki *testPKI, token string, h http.Handler) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("/edge/", http.StripPrefix("/edge", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token != "" && r.Header.Get("Authorization") != "Bearer "+token {
			http.Error(w, "token", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})))
	ts := httptest.NewUnstartedServer(mux)
	ts.TLS = &tls.Config{
		Certificates: []tls.Certificate{pki.server}, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: pki.pool, MinVersion: tls.VersionTLS13,
	}
	ts.StartTLS()
	t.Cleanup(ts.Close)
	return ts
}

// TestAgentTeeOverHTTPS: an agent reading the payee's tee over https with
// mutual TLS and a token, behind a path prefix, reads and verifies the
// same records and reaches the same gate as an agent reading the station
// directly. A tee with a hole is ErrTeeGap over https as well.
func TestAgentTeeOverHTTPS(t *testing.T) {
	t.Parallel()
	r := newRig(t, nil)
	r.start()
	for k := uint64(1); k <= 2; k++ {
		r.period(k, 2_000_000, 10_000)
	}
	q := r.payee()
	pki := newTestPKI(t, t.TempDir(), "payee")
	ts := mtlsTee(t, pki, "s3cret", r.sv.TeeHandler())
	vars := map[string]string{
		"BFLOW_PAYEE_TEE_CA": pki.caFile, "BFLOW_PAYEE_TEE_CERT": pki.certFile,
		"BFLOW_PAYEE_TEE_KEY": pki.keyFile, "BFLOW_PAYEE_TEE_TOKEN": "s3cret",
	}
	cl, err := PayeeTeeClient(ts.URL+"/edge", env(vars))
	if err != nil {
		t.Fatal(err)
	}
	remote := r.newTestAgent(cl)
	if err := remote.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	local := r.newTestAgent(stationTee{st: q})
	if err := local.Follow(r.ctx); err != nil {
		t.Fatal(err)
	}
	ri, li := remote.Info(), local.Info()
	if !remote.CaughtUp() || len(ri.Refused) != 0 || ri.Since == 0 {
		t.Fatalf("remote agent: caught up %v, %+v", remote.CaughtUp(), ri)
	}
	if ri.Since != li.Since || ri.Reconciled != li.Reconciled || ri.BestSeq != li.BestSeq || ri.BestCum != li.BestCum || ri.ActiveLeg != li.ActiveLeg {
		t.Fatalf("remote %+v, local %+v", ri, li)
	}
	if ri.Gate == nil || li.Gate == nil || ri.Gate.State != li.Gate.State || ri.Gate.Action != li.Gate.Action || ri.Gate.Reason != li.Gate.Reason {
		t.Fatalf("remote gate %+v, local gate %+v", ri.Gate, li.Gate)
	}

	// The token alone does not pass a server that requires a certificate.
	noCert, err := PayeeTeeClient(ts.URL+"/edge", env(map[string]string{"BFLOW_PAYEE_TEE_CA": pki.caFile, "BFLOW_PAYEE_TEE_TOKEN": "s3cret"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := noCert.Tee(r.ctx, q.Channel().String(), 0); err == nil {
		t.Fatal("a client with no certificate read the tee")
	}
	// A wrong token is refused by the proxy.
	bad := map[string]string{}
	for k, v := range vars {
		bad[k] = v
	}
	bad["BFLOW_PAYEE_TEE_TOKEN"] = "wrong"
	wrongTok, err := PayeeTeeClient(ts.URL+"/edge", env(bad))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wrongTok.Tee(r.ctx, q.Channel().String(), 0); err == nil || errors.Is(err, ErrTeeUnknown) {
		t.Fatalf("a wrong token: %v", err)
	}

	// A tee with a hole, served over https.
	recs := q.Tee(0, 0).Records
	cut := len(recs) / 2
	holed := &fakeTee{recs: append(append([]TeeRecord(nil), recs[:cut]...), recs[cut+1:]...)}
	gapTS := mtlsTee(t, pki, "", http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		resp, _ := holed.Tee(req.Context(), req.URL.Query().Get("channel"), 0)
		_ = json.NewEncoder(w).Encode(resp)
	}))
	gapCl, err := PayeeTeeClient(gapTS.URL+"/edge/", env(vars))
	if err != nil {
		t.Fatal(err)
	}
	ag := r.newTestAgent(gapCl)
	if err := ag.Follow(r.ctx); !errors.Is(err, ErrTeeGap) || !ag.Settled() || ag.Info().Since != uint64(cut) {
		t.Fatalf("a tee with a hole over https: %v, settled %v, since %d", err, ag.Settled(), ag.Info().Since)
	}
}

// TestTeeOverHTTPSRefusesBadPeers: a server certificate from another CA, a
// client certificate from another CA and a server held to TLS 1.2 all
// fail the read.
func TestTeeOverHTTPSRefusesBadPeers(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	pki, other := newTestPKI(t, dir, "payee"), newTestPKI(t, dir, "other")
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"channel_id":"c","first":0,"last":0,"next":0,"records":[]}`))
	})
	ts := mtlsTee(t, pki, "", ok)
	ctx := context.Background()
	read := func(vars map[string]string, url string) error {
		cl, err := PayeeTeeClient(url, env(vars))
		if err != nil {
			t.Fatal(err)
		}
		_, err = cl.Tee(ctx, "c", 0)
		return err
	}
	good := map[string]string{"BFLOW_PAYEE_TEE_CA": pki.caFile, "BFLOW_PAYEE_TEE_CERT": pki.certFile, "BFLOW_PAYEE_TEE_KEY": pki.keyFile}
	if err := read(good, ts.URL+"/edge"); err != nil {
		t.Fatalf("the good client: %v", err)
	}
	if err := read(map[string]string{"BFLOW_PAYEE_TEE_CA": pki.caFile, "BFLOW_PAYEE_TEE_CERT": other.certFile, "BFLOW_PAYEE_TEE_KEY": other.keyFile}, ts.URL+"/edge"); err == nil {
		t.Fatal("a client certificate from another CA read the tee")
	}
	if err := read(map[string]string{"BFLOW_PAYEE_TEE_CA": other.caFile, "BFLOW_PAYEE_TEE_CERT": pki.certFile, "BFLOW_PAYEE_TEE_KEY": pki.keyFile}, ts.URL+"/edge"); err == nil {
		t.Fatal("a server certificate from another CA was trusted")
	}
	old := httptest.NewUnstartedServer(ok)
	old.TLS = &tls.Config{Certificates: []tls.Certificate{pki.server}, MaxVersion: tls.VersionTLS12}
	old.StartTLS()
	defer old.Close()
	if err := read(good, old.URL); err == nil {
		t.Fatal("a TLS 1.2 server was read")
	}
}

// TestPayeeTeeClientRefusals: plain http to a host off loopback, https
// with no CA or with nothing to authenticate the agent, partial TLS
// settings, TLS settings on plain http and malformed URLs are refused.
func TestPayeeTeeClientRefusals(t *testing.T) {
	t.Parallel()
	pki := newTestPKI(t, t.TempDir(), "payee")
	full := map[string]string{"BFLOW_PAYEE_TEE_CA": pki.caFile, "BFLOW_PAYEE_TEE_CERT": pki.certFile, "BFLOW_PAYEE_TEE_KEY": pki.keyFile}
	for _, c := range []struct {
		addr string
		vars map[string]string
		want error
	}{
		{"192.0.2.1:9601", nil, labchain.ErrNotLoopback},
		{"http://192.0.2.1:9601", nil, labchain.ErrNotLoopback},
		{"http://tee.example:9601", full, labchain.ErrNotLoopback},
		{"https://tee.example", map[string]string{"BFLOW_PAYEE_TEE_TOKEN": "t"}, ErrTeeAddr},
		{"https://tee.example", map[string]string{"BFLOW_PAYEE_TEE_CA": pki.caFile}, ErrTeeAddr},
		{"https://tee.example", map[string]string{"BFLOW_PAYEE_TEE_CA": pki.caFile, "BFLOW_PAYEE_TEE_CERT": pki.certFile}, ErrTeeAddr},
		{"https://tee.example", map[string]string{"BFLOW_PAYEE_TEE_CA": pki.caFile, "BFLOW_PAYEE_TEE_KEY": pki.keyFile}, ErrTeeAddr},
		{"https://tee.example", map[string]string{"BFLOW_PAYEE_TEE_CERT": pki.certFile, "BFLOW_PAYEE_TEE_KEY": pki.keyFile}, ErrTeeAddr},
		{"https://tee.example", map[string]string{"BFLOW_PAYEE_TEE_CA": pki.keyFile, "BFLOW_PAYEE_TEE_TOKEN": "t"}, ErrTeeAddr},
		{"127.0.0.1:9601", full, ErrTeeAddr},
		{"http://127.0.0.1:9601", full, ErrTeeAddr},
		{"https://u:p@tee.example", full, ErrTeeAddr},
		{"https://tee.example/?a=b", full, ErrTeeAddr},
		{"https://", full, ErrTeeAddr},
		{"ftp://tee.example", full, ErrTeeAddr},
	} {
		if _, err := PayeeTeeClient(c.addr, env(c.vars)); !errors.Is(err, c.want) {
			t.Errorf("%s %v: %v, want %v", c.addr, c.vars, err, c.want)
		}
	}
	for _, c := range []struct {
		addr string
		vars map[string]string
	}{
		{"127.0.0.1:9601", nil},
		{"http://127.0.0.1:9601", nil},
		{"http://[::1]:9601", map[string]string{"BFLOW_PAYEE_TEE_TOKEN": "t"}},
		{"https://tee.example:8443/edge", full},
		{"https://tee.example", map[string]string{"BFLOW_PAYEE_TEE_CA": pki.caFile, "BFLOW_PAYEE_TEE_TOKEN": "t"}},
	} {
		if _, err := PayeeTeeClient(c.addr, env(c.vars)); err != nil {
			t.Errorf("%s %v: %v", c.addr, c.vars, err)
		}
	}
}
