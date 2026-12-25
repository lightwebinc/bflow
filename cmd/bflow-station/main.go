// Command bflow-station runs a station with many channels (station.Host):
// one payee lane for every channel its neighbors pay it on, its own payer
// half for each net-settle neighbor, and the net settlement step of every
// net-settle link each period. Lab chain only.
//
// The host config file (JSON) names the station's key, the lab chain, the
// lane address, the state directory and the neighbors; a net-settle
// neighbor names the payer half: its contract (proposed when there is no
// state file yet), its state file and the neighbor's lane address. Meters
// are not wired here: readings reach the channels through the meter seam.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/lightwebinc/bcommon/sigbackend"
	"github.com/lightwebinc/bflow/core/contract"
	"github.com/lightwebinc/bflow/core/keys"
	"github.com/lightwebinc/bflow/internal/enforce"
	"github.com/lightwebinc/bflow/internal/labchain"
	"github.com/lightwebinc/bflow/internal/station"
)

// Config is the host config file.
type Config struct {
	LabKey    string     `json:"lab_key"`  // LAB ONLY: a deterministic lab identity by label
	KeyFile   string     `json:"key_file"` // or a 32-byte private key as hex
	Chain     string     `json:"chain"`    // lab chain API and faucet (loopback)
	Listen    string     `json:"listen"`   // the station's payment lane
	StateDir  string     `json:"state_dir"`
	Step      string     `json:"step"` // step interval (default 1s)
	Session   string     `json:"session"`
	Schedules []string   `json:"schedules"`
	LabMine   bool       `json:"lab_mine"`
	Neighbors []Neighbor `json:"neighbors"`
}

// Neighbor is one neighbor in the host config file.
type Neighbor struct {
	Name        string `json:"name"`
	Key         string `json:"key"`
	Relation    string `json:"relation"`
	Standing    bool   `json:"standing"`
	ScheduleRef string `json:"schedule_ref"`
	Pays        *Pays  `json:"pays"`
}

// Pays is this station's payer half to a net-settle neighbor.
type Pays struct {
	Contract string `json:"contract"` // proposed when State does not exist yet
	State    string `json:"state"`
	Addr     string `json:"addr"` // the neighbor's payment lane
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fs := flag.NewFlagSet("bflow-station", flag.ExitOnError)
	path := fs.String("config", "", "host config file (JSON)")
	_ = fs.Parse(os.Args[1:])
	os.Exit(run(ctx, *path, os.Stderr))
}

// half is an attached payer half and its lane.
type half struct {
	name string
	addr string
	st   *station.Station
	link *station.Link
}

func run(ctx context.Context, path string, log io.Writer) int {
	say := func(format string, a ...any) { _, _ = fmt.Fprintf(log, "bflow-station: "+format+"\n", a...) }
	cfg, err := load(path)
	if err != nil {
		say("%v", err)
		return 2
	}
	sigbackend.InstallBest()
	every := time.Second
	if cfg.Step != "" {
		if every, err = time.ParseDuration(cfg.Step); err != nil || every <= 0 {
			say("step %q", cfg.Step)
			return 2
		}
	}
	payeeDir := filepath.Join(cfg.StateDir, "payee")
	for _, n := range cfg.Neighbors {
		if n.Pays == nil {
			continue
		}
		if inside(payeeDir, n.Pays.State) {
			say("neighbor %s: %s is inside %s, the payee channels' directory", n.Name, n.Pays.State, payeeDir)
			return 2
		}
	}
	unlock, err := station.LockStateDir(payeeDir)
	if err != nil {
		say("%v", err)
		return 2
	}
	defer unlock()
	d, err := station.LoadDeriver(cfg.KeyFile, cfg.LabKey)
	if err != nil {
		say("%v", err)
		return 2
	}
	sch, err := station.LoadSchedules(cfg.Schedules)
	if err != nil {
		say("%v", err)
		return 2
	}
	client, err := labchain.NewClient(cfg.Chain)
	if err != nil {
		say("%v", err)
		return 2
	}
	faucet, err := station.NewFaucetClient(cfg.Chain)
	if err != nil {
		say("%v", err)
		return 2
	}
	logEv := func(role contract.Role, ch string, e station.Event) {
		say("%s %s %.8s %-20s %s", e.At, role, ch, e.Kind, e.Detail)
	}
	base := station.Config{Deriver: d, Schedules: sch, Chain: client, Session: cfg.Session,
		Policy: station.Policy{MineOnBroadcast: cfg.LabMine}, Log: logEv}
	hc := station.HostConfig{StateDir: payeeDir, Payee: base}
	hc.Payee.Board = enforce.NewBoard(enforce.Throttle{}, time.Now)
	for _, n := range cfg.Neighbors {
		k, err := keys.ParsePubKeyHex(n.Key)
		if err != nil {
			say("neighbor %s: %v", n.Name, err)
			return 2
		}
		hc.Neighbors = append(hc.Neighbors, station.Neighbor{Name: n.Name, Key: k, Relation: n.Relation, Standing: n.Standing, ScheduleRef: n.ScheduleRef})
	}
	h, err := station.NewHost(ctx, hc)
	if err != nil {
		say("%v", err)
		return 2
	}
	defer h.Close()
	var halves []*half
	defer func() {
		for _, x := range halves {
			if x.link != nil {
				x.link.Close()
			}
		}
	}()
	for _, n := range cfg.Neighbors {
		if n.Pays == nil {
			continue
		}
		pc := base
		pc.Role, pc.NetSettle = contract.RolePayer, true
		pc.Wallet = &station.LabWallet{D: d, F: faucet}
		pc.StatePath = n.Pays.State
		// The payer half's state file is this process's alone while it
		// runs (as for bflow-payer and bflow-claim): two processes on one
		// file would each fund and sign over the other.
		release, err := station.LockState(n.Pays.State)
		if err != nil {
			say("neighbor %s: %s: %v", n.Name, n.Pays.State, err)
			return 2
		}
		defer release()
		if code := unsettled(h, n, say); code != 0 {
			return code
		}
		var st *station.Station
		_, serr := os.Stat(n.Pays.State)
		switch {
		case serr == nil:
			if st, err = station.Restore(ctx, pc); err != nil {
				say("neighbor %s: resume: %v", n.Name, err)
				return 1
			}
			say("neighbor %s: resumed channel %s", n.Name, st.Channel())
		case !errors.Is(serr, fs.ErrNotExist):
			say("neighbor %s: state: %v", n.Name, serr)
			return 1
		default:
			if pc.Contract, err = station.LoadContract(n.Pays.Contract); err != nil {
				say("neighbor %s: contract: %v", n.Name, err)
				return 2
			}
			if st, err = station.NewPayer(pc); err != nil {
				say("neighbor %s: %v", n.Name, err)
				return 2
			}
			say("neighbor %s: proposing channel %s", n.Name, st.Channel())
		}
		if err := h.Attach(n.Name, st); err != nil {
			say("%v", err)
			return 2
		}
		halves = append(halves, &half{name: n.Name, addr: n.Pays.Addr, st: st})
	}
	if err := h.Server().Listen(cfg.Listen); err != nil {
		say("%v", err)
		return 2
	}
	say("listening on %s, %d neighbors, step %s, signature backend %s", h.Server().Addr(), len(cfg.Neighbors), every, sigbackend.Name())
	t := time.NewTicker(every)
	defer t.Stop()
	lastErr := map[string]string{}
	for {
		for _, x := range halves {
			if x.link != nil {
				select {
				case <-x.link.Done():
					x.link.Close()
					x.link = nil
					say("neighbor %s: lane closed, redialing", x.name)
				default:
				}
			}
			if x.link == nil {
				if x.link, err = x.st.Connect(ctx, x.addr); err != nil {
					say("neighbor %s: connect: %v", x.name, err)
					x.link = nil
				} else {
					say("neighbor %s: connected to %s", x.name, x.addr)
				}
			}
		}
		if err := h.Step(ctx); err != nil {
			say("%v", err)
		}
		for _, v := range h.Neighbors() {
			if v.LastErr != lastErr[v.Name] {
				if v.LastErr == "" {
					say("neighbor %s: recovered", v.Name)
				} else {
					say("neighbor %s: %s", v.Name, v.LastErr)
				}
				lastErr[v.Name] = v.LastErr
			}
		}
		select {
		case <-ctx.Done():
			say("stopped")
			return 0
		case <-t.C:
		}
	}
}

// unsettled refuses to start while a payer state file to this neighbor
// other than pays.state still has a period not final: the daemon steps
// one channel per neighbor, so that file's period would never finish.
// Changing channels is: close the link, run on the old pays.state until
// its ledger is final, then point pays.state at a new path. It scans only
// the directory pays.state is in (a file elsewhere is not seen), comparing
// paths with symbolic links resolved, so a link to pays.state is
// pays.state.
func unsettled(h *station.Host, n Neighbor, say func(string, ...any)) int {
	k, err := keys.ParsePubKeyHex(n.Key)
	if err != nil {
		say("neighbor %s: %v", n.Name, err)
		return 2
	}
	key := keys.PubKeyHex(k)
	listed := map[string]bool{}
	if a, err := resolve(n.Pays.State); err == nil {
		listed[a] = true
	}
	dir := filepath.Dir(n.Pays.State)
	ents, err := os.ReadDir(dir)
	if err != nil {
		say("neighbor %s: %v", n.Name, err)
		return 1
	}
	for _, e := range ents {
		f := filepath.Join(dir, e.Name())
		r, err := resolve(f)
		if e.IsDir() || !strings.HasSuffix(f, ".json") || err != nil || listed[r] {
			continue
		}
		ns, err := station.StateNet(f)
		if err != nil || ns.Role != contract.RolePayer || ns.Payee != key {
			continue
		}
		if ns.Open > 0 {
			say("neighbor %s: %s pays this neighbor and has %d periods not final: wait until that channel settles (run with it as pays.state) before starting another", n.Name, f, ns.Open)
			return 2
		}
		if !ns.Closed {
			say("neighbor %s: %s pays this neighbor and is not closed: close that channel and wait until it settles (run with it as pays.state) before starting another", n.Name, f)
			return 2
		}
		// Closed and final, but a crash between the two halves' close
		// saves can leave its paid half open: finish that close.
		if h.ClosePaidOf(ns.Channel) {
			say("neighbor %s: closed the paid half paired with %s (its payer half closed)", n.Name, f)
		}
	}
	return 0
}

// resolve is path with its directory's symbolic links resolved (the file
// itself may not exist yet).
func resolve(path string) (string, error) {
	a, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if r, err := filepath.EvalSymlinks(a); err == nil {
		return r, nil
	}
	dir, err := resolve(filepath.Dir(a)) // ends at the root, which resolves
	if err != nil {
		return a, err
	}
	return filepath.Join(dir, filepath.Base(a)), nil
}

// inside reports whether path lies in dir, symbolic links resolved.
func inside(dir, path string) bool {
	a, err1 := resolve(dir)
	b, err2 := resolve(path)
	if err1 != nil || err2 != nil {
		return false
	}
	rel, err := filepath.Rel(a, b)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// load reads and checks the host config file.
func load(path string) (*Config, error) {
	if path == "" {
		return nil, errors.New("-config is required")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	switch {
	case cfg.Chain == "":
		return nil, errors.New("config: chain (the lab chain) is required")
	case cfg.Listen == "":
		return nil, errors.New("config: listen is required")
	case cfg.StateDir == "":
		return nil, errors.New("config: state_dir is required")
	}
	for _, n := range cfg.Neighbors {
		if p := n.Pays; p != nil && (p.State == "" || p.Addr == "") {
			return nil, fmt.Errorf("config: neighbor %s: pays needs state and addr", n.Name)
		}
	}
	return &cfg, nil
}
