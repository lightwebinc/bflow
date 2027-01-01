package labchain

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/transaction/chaintracker"
)

// The loopback API, for daemons in separate processes. Every
// listener and every client refuses a non-loopback address.
//
//	POST /v1/tx                 body: raw transaction bytes -> {"txid"}
//	POST /v1/mine?n=<1..100>    -> {"height"}   coinbase: lab chain only (development and tests)
//	GET  /v1/height             -> {"height"}
//	GET  /v1/root?height=<h>    -> {"height","root"} (root in display hex)
//	GET  /v1/tx/<txid>/beef     -> Atomic BEEF bytes
//	GET  /v1/tx/<txid>/status   -> {"known","height","confirmations"}
//	GET  /v1/tx/<txid>/spender/<vout> -> {"txid","raw"} of the spender, {} when unspent

// MaxMinePerCall bounds POST /v1/mine.
const MaxMinePerCall = 100

// maxBEEF bounds a BEEF response a client reads.
const maxBEEF = 16 << 20

// ErrNotLoopback refuses a bind or a dial to anything but a loopback IP.
var ErrNotLoopback = errors.New("labchain: address is not a loopback IP literal")

// CheckLoopback accepts host:port only when host is a loopback IP literal.
// Names, including "localhost", are refused: resolution could leave the host.
func CheckLoopback(hostport string) error {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrNotLoopback, err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%w: %q", ErrNotLoopback, hostport)
	}
	return nil
}

// Listen opens a loopback-only TCP listener.
func Listen(addr string) (net.Listener, error) {
	if err := CheckLoopback(addr); err != nil {
		return nil, err
	}
	return net.Listen("tcp", addr)
}

// Handler serves the loopback API for c.
func (c *Chain) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/tx", func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > MaxTxBytes {
			http.Error(w, ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxTxBytes))
		if err != nil {
			http.Error(w, ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		txid, err := c.SubmitRaw(raw)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnprocessableEntity)
			return
		}
		writeJSON(w, map[string]string{"txid": txid.String()})
	})
	mux.HandleFunc("POST /v1/mine", func(w http.ResponseWriter, r *http.Request) {
		n := 1
		if s := r.URL.Query().Get("n"); s != "" {
			v, err := strconv.Atoi(s)
			if err != nil || v < 1 || v > MaxMinePerCall {
				http.Error(w, "n outside [1, 100]", http.StatusBadRequest)
				return
			}
			n = v
		}
		if err := c.MineEmpty(n); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, map[string]uint32{"height": c.Height()})
	})
	mux.HandleFunc("GET /v1/height", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, map[string]uint32{"height": c.Height()})
	})
	mux.HandleFunc("GET /v1/root", func(w http.ResponseWriter, r *http.Request) {
		h, err := strconv.ParseUint(r.URL.Query().Get("height"), 10, 32)
		if err != nil {
			http.Error(w, "bad height", http.StatusBadRequest)
			return
		}
		hdr, ok := c.store.Header(uint32(h))
		if !ok {
			http.Error(w, "no block at height", http.StatusNotFound)
			return
		}
		writeJSON(w, map[string]any{"height": h, "root": hdr.MerkleRoot.String()})
	})
	mux.HandleFunc("GET /v1/tx/{txid}/beef", func(w http.ResponseWriter, r *http.Request) {
		txid, err := chainhash.NewHashFromHex(r.PathValue("txid"))
		if err != nil || len(r.PathValue("txid")) != 64 {
			http.Error(w, "bad txid", http.StatusBadRequest)
			return
		}
		b, err := c.AtomicBEEF(*txid)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET /v1/tx/{txid}/spender/{vout}", func(w http.ResponseWriter, r *http.Request) {
		txid, err := chainhash.NewHashFromHex(r.PathValue("txid"))
		vout, verr := strconv.ParseUint(r.PathValue("vout"), 10, 32)
		if err != nil || verr != nil || len(r.PathValue("txid")) != 64 {
			http.Error(w, "bad outpoint", http.StatusBadRequest)
			return
		}
		out := map[string]string{}
		if by, ok := c.SpentBy(transaction.Outpoint{Txid: *txid, Index: uint32(vout)}); ok {
			if tx, err := c.Transaction(by); err == nil {
				out["txid"], out["raw"] = by.String(), hex.EncodeToString(tx.Bytes())
			}
		}
		writeJSON(w, out)
	})
	mux.HandleFunc("GET /v1/tx/{txid}/status", func(w http.ResponseWriter, r *http.Request) {
		txid, err := chainhash.NewHashFromHex(r.PathValue("txid"))
		if err != nil || len(r.PathValue("txid")) != 64 {
			http.Error(w, "bad txid", http.StatusBadRequest)
			return
		}
		writeJSON(w, c.TxStatus(*txid))
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// Client talks to a lab chain over the loopback API. It implements go-sdk's
// chaintracker.ChainTracker, so a daemon's SPV runs against the lab chain
// without holding it in process.
type Client struct {
	base string
	hc   *http.Client
}

var _ chaintracker.ChainTracker = (*Client)(nil)

// NewClient returns a client for http://<hostport>, refusing a non-loopback
// address.
func NewClient(hostport string) (*Client, error) {
	if err := CheckLoopback(hostport); err != nil {
		return nil, err
	}
	return &Client{base: "http://" + hostport, hc: &http.Client{Timeout: 10 * time.Second}}, nil
}

func (cl *Client) do(ctx context.Context, method, path string, body []byte, limit int64) ([]byte, error) {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, cl.base+path, rd)
	if err != nil {
		return nil, err
	}
	resp, err := cl.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("labchain: response above %d bytes", limit)
	}
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("labchain: %s %s: %d %s", method, path, resp.StatusCode, bytes.TrimSpace(b))
		if resp.StatusCode == http.StatusNotFound && bytes.HasPrefix(b, []byte(ErrNotFound.Error())) {
			err = fmt.Errorf("%w (%w)", err, ErrNotFound)
		}
		return nil, err
	}
	return b, nil
}

func (cl *Client) getJSON(ctx context.Context, method, path string, body []byte, v any) error {
	b, err := cl.do(ctx, method, path, body, 4096)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// CurrentHeight implements chaintracker.ChainTracker.
func (cl *Client) CurrentHeight(ctx context.Context) (uint32, error) {
	var r struct {
		Height uint32 `json:"height"`
	}
	err := cl.getJSON(ctx, http.MethodGet, "/v1/height", nil, &r)
	return r.Height, err
}

// IsValidRootForHeight implements chaintracker.ChainTracker. A height with
// no block is an invalid root, not an error.
func (cl *Client) IsValidRootForHeight(ctx context.Context, root *chainhash.Hash, height uint32) (bool, error) {
	if root == nil {
		return false, nil
	}
	var r struct {
		Root string `json:"root"`
	}
	err := cl.getJSON(ctx, http.MethodGet, "/v1/root?height="+strconv.FormatUint(uint64(height), 10), nil, &r)
	if err != nil {
		return false, nil
	}
	got, err := chainhash.NewHashFromHex(r.Root)
	if err != nil {
		return false, err
	}
	return *got == *root, nil
}

// Submit posts raw transaction bytes.
func (cl *Client) Submit(ctx context.Context, raw []byte) (chainhash.Hash, error) {
	if len(raw) > MaxTxBytes {
		return chainhash.Hash{}, ErrTooLarge
	}
	var r struct {
		Txid string `json:"txid"`
	}
	if err := cl.getJSON(ctx, http.MethodPost, "/v1/tx", raw, &r); err != nil {
		return chainhash.Hash{}, err
	}
	h, err := chainhash.NewHashFromHex(r.Txid)
	if err != nil {
		return chainhash.Hash{}, err
	}
	return *h, nil
}

// Mine mines n blocks and returns the new height. Coinbase: only on the
// local test chain (development and tests).
func (cl *Client) Mine(ctx context.Context, n int) (uint32, error) {
	var r struct {
		Height uint32 `json:"height"`
	}
	err := cl.getJSON(ctx, http.MethodPost, "/v1/mine?n="+url.QueryEscape(strconv.Itoa(n)), nil, &r)
	return r.Height, err
}

// AtomicBEEF fetches a transaction as Atomic BEEF. One the chain does not
// know is ErrNotFound.
func (cl *Client) AtomicBEEF(ctx context.Context, txid chainhash.Hash) ([]byte, error) {
	return cl.do(ctx, http.MethodGet, "/v1/tx/"+txid.String()+"/beef", nil, maxBEEF)
}

// SpentBy is the transaction the chain shows spending op, mined or not, or
// nil when it shows none.
func (cl *Client) SpentBy(ctx context.Context, op transaction.Outpoint) (*transaction.Transaction, error) {
	b, err := cl.do(ctx, http.MethodGet, "/v1/tx/"+op.Txid.String()+"/spender/"+strconv.FormatUint(uint64(op.Index), 10), nil, 2*MaxTxBytes+4096)
	if err != nil {
		return nil, err
	}
	var r struct {
		Txid string `json:"txid"`
		Raw  string `json:"raw"`
	}
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	if r.Txid == "" {
		return nil, nil
	}
	raw, err := hex.DecodeString(r.Raw)
	if err != nil {
		return nil, err
	}
	tx, err := transaction.NewTransactionFromBytes(raw)
	if err != nil {
		return nil, err
	}
	if tx.TxID().String() != r.Txid {
		return nil, fmt.Errorf("labchain: spender %s answered with another transaction", r.Txid)
	}
	return tx, nil
}

// TxStatus fetches a transaction's status.
func (cl *Client) TxStatus(ctx context.Context, txid chainhash.Hash) (Status, error) {
	var s Status
	err := cl.getJSON(ctx, http.MethodGet, "/v1/tx/"+txid.String()+"/status", nil, &s)
	return s, err
}
