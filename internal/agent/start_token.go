package agent

// Synapse's start token (design D33).
//
// The container engine can carry out a start of Synapse whose request
// returned an error, later, and anything with access to the engine (a bare
// `compose up`) can start Synapse too. Neither is something the agent can
// prevent. So the Synapse container runs synha's start gate as its entrypoint
// (deploy/compose/synapse-start.sh), which starts Synapse only while a token
// exists in synapse.start_token_dir and its time has not passed, and otherwise
// exits with status 77. The agent writes the token right before it asks
// the engine to start Synapse, with the time until which the start is allowed
// (the serving lease's stop in automatic mode); it deletes it when the start
// failed or Synapse must not run here, and when the agent starts. Every write
// and delete is durable before it counts: the file and its directory are
// synced.
//
// The serving machine (internal/serve) counts a start as in doubt while a
// token may exist; in manual mode the token only keeps foreign starts out.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

const (
	// startTokenFile is the token's name in synapse.start_token_dir.
	startTokenFile = "token"
	// startGateScript is the start gate's file name; the Synapse container's
	// entrypoint names it.
	startGateScript = "synapse-start.sh"
	// startTokenMargin is how long after a token's time a start that read it
	// may still be coming up.
	startTokenMargin = time.Second
	// manualTokenFor is how long a token allows a start in manual mode, which
	// has no serving lease: long enough for the engine to run the container's
	// entrypoint.
	manualTokenFor = 30 * time.Second
)

// startToken is the token file.
type startToken struct {
	// NotAfter is the Unix time, in seconds, until which a start is allowed.
	NotAfter float64 `json:"not_after"`
	// NotAfterUTC is the same, for people.
	NotAfterUTC string `json:"not_after_utc"`
	// BootID is the host's boot ID (/proc/sys/kernel/random/boot_id);
	// BootUntil the host's uptime (/proc/uptime, seconds, which counts
	// suspend) until which a start is allowed, and BootWritten its uptime
	// when the token was written. The gate refuses another boot, an uptime at
	// or past BootUntil, and one below BootWritten (an uptime that is not the
	// host's, such as one lxcfs gives each container), whatever the wall
	// clock says.
	BootID      string  `json:"boot_id"`
	BootUntil   float64 `json:"boot_until"`
	BootWritten float64 `json:"boot_written"`
	Node        string  `json:"node"`
	Epoch       uint64  `json:"epoch,omitempty"`
	Nonce       string  `json:"nonce,omitempty"`
}

func (a *Agent) startTokenPath() string {
	return filepath.Join(a.cfg.Synapse.StartTokenDir, startTokenFile)
}

// writeStartToken writes the token durably (temporary file, sync, rename,
// sync of the directory), allowing a start until notAfter on the wall clock
// and until bootUntil on the boot clock. A write that is in place but not
// durable counts as failed: the start is not made, and the token is deleted.
func (a *Agent) writeStartToken(notAfter time.Time, bootUntil serve.Boot, epoch uint64, nonce string) error {
	if a.cfg.Synapse.StartTokenDir == "" {
		return errors.New("synapse.start_token_dir is not set")
	}
	id, up, err := a.boot()
	switch {
	case err != nil:
		return fmt.Errorf("the boot clock cannot be read, which the start token needs: %w", err)
	case bootUntil.ID == "" || bootUntil.ID != id:
		return fmt.Errorf("the start token's boot deadline is for boot %q, the host is in boot %q", bootUntil.ID, id)
	}
	tok := startToken{NotAfter: float64(notAfter.UnixNano()) / 1e9, NotAfterUTC: notAfter.UTC().Format(time.RFC3339Nano),
		BootID: id, BootUntil: bootUntil.Up.Seconds(), BootWritten: up.Seconds(),
		Node: a.cfg.NodeID, Epoch: epoch, Nonce: nonce}
	data, err := json.Marshal(tok)
	if err != nil {
		return err
	}
	// Readable by the Synapse container whatever user it starts as.
	if err := os.MkdirAll(a.cfg.Synapse.StartTokenDir, 0o755); err != nil { // #nosec G301 -- holds nothing secret
		return fmt.Errorf("create the start token directory: %w", err)
	}
	if err := writeFileAtomic(a.startTokenPath(), append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("write the start token %s: %w", a.startTokenPath(), err)
	}
	return nil
}

// deleteStartToken deletes the token durably; one that is not there counts
// as deleted once the directory is synced.
func (a *Agent) deleteStartToken() error {
	dir := a.cfg.Synapse.StartTokenDir
	if dir == "" {
		return nil
	}
	err := os.Remove(a.startTokenPath())
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if _, serr := os.Stat(dir); errors.Is(serr, fs.ErrNotExist) {
			return nil
		}
	case err != nil:
		return fmt.Errorf("delete the start token %s: %w", a.startTokenPath(), err)
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open the start token directory: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync the start token directory: %w", err)
	}
	return nil
}

// startTokenBoot is the boot deadline of the token on disk, when it can be
// read.
func (a *Agent) startTokenBoot() (serve.Boot, bool) {
	data, err := os.ReadFile(a.startTokenPath())
	if err != nil {
		return serve.Boot{}, false
	}
	var tok startToken
	if err := json.Unmarshal(data, &tok); err != nil || tok.BootID == "" || tok.BootUntil <= 0 {
		return serve.Boot{}, false
	}
	return serve.Boot{ID: tok.BootID, Up: time.Duration(tok.BootUntil * float64(time.Second))}, true
}

// startGateProblem says why the Synapse container does not run synha's start
// gate with the token directory mounted read-only at dir, or "" when it does.
func startGateProblem(ct engine.Container, dir string) string {
	gated := false
	for _, e := range ct.Entrypoint {
		if path.Base(e) == startGateScript {
			gated = true
		}
	}
	if !gated {
		ep := strings.Join(ct.Entrypoint, " ")
		if ep == "" {
			ep = "the image's own"
		}
		return fmt.Sprintf("its entrypoint (%s) is not synha's start gate %s", ep, startGateScript)
	}
	for _, m := range ct.Mounts {
		if path.Clean(m.Destination) != path.Clean(dir) {
			continue
		}
		if m.RW {
			return fmt.Sprintf("it mounts the start token directory %s read-write; mount it read-only", dir)
		}
		return ""
	}
	return fmt.Sprintf("it does not mount the start token directory at %s", dir)
}

// synapseStartGate inspects the Synapse container's start gate: problem is
// "" when it runs synha's gate with the token directory mounted.
func (a *Agent) synapseStartGate(ctx context.Context) (problem string, err error) {
	ct, err := a.eng.Find(ctx, a.synapseRef)
	if err != nil {
		return "", err
	}
	return startGateProblem(ct, a.cfg.Synapse.StartTokenDir), nil
}

// startGateMessage is the status text of a Synapse container without the
// start gate.
func startGateMessage(problem string, required bool) string {
	msg := "the Synapse container does not run synha's start gate (" + problem + "), so a start that synha did not make, " +
		"or one the container engine carries out late, starts Synapse; recreate it from the compose file of this release " +
		"(`compose up --no-start --force-recreate synapse`)"
	if required {
		msg += ". In automatic mode Synapse is not started here until then"
	}
	return msg
}

// LocalSynapseStartGate inspects the local Synapse container for `auto init`,
// `auto join` and `auto check`: problem is "" when it runs synha's start gate
// with the token directory mounted read-only (D33) and, when leaseDir is
// set, the gate watches the serving lease in leaseDir (D39).
func LocalSynapseStartGate(ctx context.Context, eng engine.Engine, ref engine.Ref, dir, leaseDir string) (string, error) {
	ct, err := eng.Find(ctx, ref)
	if err != nil {
		return "", err
	}
	if p := startGateProblem(ct, dir); p != "" {
		return p, nil
	}
	if leaseDir != "" {
		if p := leaseWatcherProblem(ct, leaseDir); p != "" {
			return "its start gate does not watch the serving lease: " + p, nil
		}
	}
	return "", nil
}

// --- manual mode -----------------------------------------------------------------

// manualStartGuard is the gate's start guard in manual mode: Synapse's
// sequences are written to the WAL (D38; a failure refuses the start), and
// the token, valid for manualTokenFor, is written right before the engine
// is asked. A
// Synapse container without the start gate needs no token (an existing
// installation keeps working; status warns), so a failed write refuses the
// start only when the container runs the gate. A failed start deletes it.
func (a *Agent) manualStartGuard(epoch uint64) func(ctx context.Context) (context.Context, func(error), error) {
	return func(ctx context.Context) (context.Context, func(error), error) {
		problem, gerr := a.synapseStartGate(ctx)
		a.noteStartGate(problem, gerr)
		if err := a.logSequences(ctx); err != nil {
			return nil, nil, err
		}
		// D40: no push from the other node writes into this node once its
		// Synapse starts (a former leader whose agent is stuck, or a promote
		// against a leader that still runs).
		endRecv, rerr := a.receiveClose()
		if rerr != nil {
			return nil, nil, rerr
		}
		err := errors.New("the boot clock cannot be read, which the start token needs")
		if id, up, berr := a.boot(); berr == nil {
			err = a.writeStartToken(a.now().Add(manualTokenFor), serve.Boot{ID: id, Up: up + manualTokenFor}, epoch, "")
		}
		if err != nil {
			if gerr == nil && problem == "" {
				a.warn.set(wStartToken, "Synapse's start token could not be written ("+err.Error()+"), so Synapse is not started")
				endRecv()
				return nil, nil, err
			}
			a.log.Debug("no start token written for a Synapse container without the start gate", "error", err)
		} else {
			a.warn.clear(wStartToken)
		}
		return ctx, func(err error) {
			if err != nil {
				a.dropStartToken("the start failed")
			}
			endRecv()
		}, nil
	}
}

// dropStartToken deletes the start token in manual mode, where Synapse must
// not run or a start failed; a failure is logged and warned about.
func (a *Agent) dropStartToken(why string) {
	if err := a.deleteStartToken(); err != nil {
		a.log.Error("could not delete Synapse's start token", "reason", why, "error", err)
		a.warn.set(wStartTokenDel, "Synapse's start token could not be deleted ("+err.Error()+"); a start of Synapse that synha "+
			"did not make can succeed until its time has passed")
		return
	}
	a.warn.clear(wStartTokenDel)
}

// noteStartGate shows in status whether the Synapse container runs the start
// gate (manual mode: a warning, nothing else changes).
func (a *Agent) noteStartGate(problem string, err error) {
	switch {
	case err != nil:
	case problem != "":
		a.warn.set(wStartGate, startGateMessage(problem, false))
	default:
		a.warn.clear(wStartGate)
	}
}
