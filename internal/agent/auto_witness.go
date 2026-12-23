package agent

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/traffic"
)

// The witness (D17) runs etcd and this agent, which serves status and nothing
// else. It has no container engine, Synapse, Postgres, traffic backend or
// file sync. The agent's code paths that need those get stand-ins that do
// nothing and fail every call, so a mistake cannot act on anything.

// errWitness is what every stand-in returns.
var errWitness = errors.New("this node is the witness: it has no container engine, Synapse or Postgres")

// newWitness builds the agent of a witness: no engine discovery, so a witness
// without a container engine socket starts.
func newWitness(cfg config.Config, log *slog.Logger) (*Agent, error) {
	return NewWithDeps(Deps{
		Config:   cfg,
		Logger:   log,
		LoadAuto: autoLoader(cfg),
		NewPeer: func(address, token string) PeerClient {
			return NewAPIPeer(address, token, cfg.Peer.Timeout, cfg.Peer.OperationTimeout)
		},
	})
}

// witnessDeps fills in the stand-ins.
func witnessDeps(d Deps) Deps {
	d.Engine = noEngine{}
	d.Gate = noGate{}
	d.Postgres = noPostgres{}
	d.NewPostgres = nil
	d.Traffic = noTraffic{}
	d.NewSyncer = nil
	if d.Credentials == nil {
		d.Credentials = noCredentials{}
	}
	if d.NewPeer == nil {
		d.NewPeer = func(address, token string) PeerClient { return noPeer{} }
	}
	return d
}

// witnessTick keeps trying to load the cluster material. Everything else the
// witness shows is read when status asks.
func (a *Agent) witnessTick() {
	_, _, _ = a.autoClients()
}

type noEngine struct{}

var _ engine.Engine = noEngine{}

func (noEngine) Info() engine.Info { return engine.Info{Kind: "none"} }
func (noEngine) Find(context.Context, engine.Ref) (engine.Container, error) {
	return engine.Container{}, errWitness
}
func (noEngine) Inspect(context.Context, string) (engine.Container, error) {
	return engine.Container{}, errWitness
}
func (noEngine) Start(context.Context, string) error               { return errWitness }
func (noEngine) Stop(context.Context, string, time.Duration) error { return errWitness }
func (noEngine) Kill(context.Context, string) error                { return errWitness }
func (noEngine) AutoStart(engine.Container) (bool, string)         { return false, "" }
func (noEngine) Events(context.Context) (<-chan engine.Event, <-chan error) {
	ev, errc := make(chan engine.Event), make(chan error, 1)
	close(ev)
	errc <- errWitness
	return ev, errc
}
func (noEngine) Exec(context.Context, string, engine.ExecOptions) (engine.Result, error) {
	return engine.Result{}, errWitness
}
func (noEngine) RunOnce(context.Context, engine.RunSpec) (engine.Result, error) {
	return engine.Result{}, errWitness
}

type noGate struct{}

func (noGate) Reconcile(context.Context, synapse.Conditions) (synapse.Status, error) {
	return synapse.Status{Reason: "this node is the witness"}, nil
}
func (noGate) Stop(context.Context) error { return nil }
func (noGate) Status() synapse.Status     { return synapse.Status{Reason: "this node is the witness"} }

type noPostgres struct{}

var _ Postgres = noPostgres{}

func (noPostgres) Running(context.Context) (bool, error) { return false, errWitness }
func (noPostgres) Start(context.Context) error           { return errWitness }
func (noPostgres) Stop(context.Context) error            { return errWitness }
func (noPostgres) Status(context.Context) (postgres.Status, error) {
	return postgres.Status{}, errWitness
}
func (noPostgres) Writable(context.Context) (bool, error)           { return false, errWitness }
func (noPostgres) InRecovery(context.Context) (bool, error)         { return false, errWitness }
func (noPostgres) Promote(context.Context) error                    { return errWitness }
func (noPostgres) WaitReplayed(context.Context, postgres.LSN) error { return errWitness }
func (noPostgres) WaitStreaming(context.Context) error              { return errWitness }
func (noPostgres) ControlData(context.Context) (postgres.ControlData, error) {
	return postgres.ControlData{}, errWitness
}
func (noPostgres) DataDirEmpty(context.Context) (bool, error) { return false, errWitness }
func (noPostgres) BaseBackup(context.Context, postgres.Primary, string, bool) error {
	return errWitness
}
func (noPostgres) Follow(context.Context, postgres.Primary, string) error { return errWitness }
func (noPostgres) Rejoin(context.Context, postgres.Primary, string) (postgres.RejoinMethod, error) {
	return "", errWitness
}
func (noPostgres) EnsureSlot(context.Context, string) error     { return errWitness }
func (noPostgres) SetSynchronous(context.Context, string) error { return errWitness }
func (noPostgres) CheckPrereqs(context.Context, postgres.CheckOptions) (postgres.Prereqs, error) {
	return postgres.Prereqs{}, errWitness
}
func (noPostgres) ApplyPrereqs(context.Context, postgres.Prereqs) (bool, error) {
	return false, errWitness
}
func (noPostgres) EnsureReplicationRole(context.Context) error    { return errWitness }
func (noPostgres) LogSequences(context.Context) (int, int, error) { return 0, 0, errWitness }
func (noPostgres) ProbeRecovery(context.Context) (postgres.Recovery, string, error) {
	return postgres.RecoveryUnknown, "", errWitness
}

type noTraffic struct{}

func (noTraffic) Name() string                                   { return "none" }
func (noTraffic) Announce(context.Context, traffic.Leader) error { return errWitness }
func (noTraffic) Withdraw(context.Context) error                 { return nil }
func (noTraffic) ReadLeader(context.Context) (traffic.Leader, error) {
	return traffic.Leader{}, traffic.ErrNoRecord
}
func (noTraffic) Independent() bool { return false }

type noCredentials struct{}

func (noCredentials) EnsureKeyPair() (string, error)              { return "", errWitness }
func (noCredentials) HostKey() (string, error)                    { return "", errWitness }
func (noCredentials) InstallPeer(context.Context, PeerInfo) error { return errWitness }
func (noCredentials) EnsureSentinel() error                       { return errWitness }

type noPeer struct{}

func (noPeer) State(context.Context) (api.NodeState, error) { return api.NodeState{}, errWitness }
func (noPeer) Demote(context.Context, api.DemoteRequest) (api.NodeState, error) {
	return api.NodeState{}, errWitness
}
func (noPeer) Join(context.Context, api.JoinRequest) (api.JoinResponse, error) {
	return api.JoinResponse{}, errWitness
}
func (noPeer) SwitchoverPromote(context.Context, api.SwitchoverPromoteRequest) (api.NodeState, error) {
	return api.NodeState{}, errWitness
}
func (noPeer) LastContact() time.Time { return time.Time{} }
