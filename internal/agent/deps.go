package agent

import (
	"context"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
)

// Leadership is the node's role and epoch, and the only way they change.
type Leadership interface {
	leadership.Provider
	// LoadError reports why an existing state file could not be used.
	LoadError() error
	Init() (leadership.State, error)
	Join(leaderEpoch uint64) (leadership.State, error)
	Promote(clusterEpoch uint64) (leadership.State, error)
	BeginDemote() (leadership.State, error)
	BecomeStandby(leaderEpoch uint64) (leadership.State, error)
	Observe(epoch uint64) (leadership.State, bool, error)
}

// Gate starts and stops Synapse.
type Gate interface {
	Reconcile(ctx context.Context, cond synapse.Conditions) (synapse.Status, error)
	Stop(ctx context.Context) error
	Status() synapse.Status
}

// Postgres is the local database, as the agent drives it.
type Postgres interface {
	Running(ctx context.Context) (bool, error)
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Status(ctx context.Context) (postgres.Status, error)
	Writable(ctx context.Context) (bool, error)
	InRecovery(ctx context.Context) (bool, error)
	Promote(ctx context.Context) error
	WaitReplayed(ctx context.Context, target postgres.LSN) error
	WaitStreaming(ctx context.Context) error
	ControlData(ctx context.Context) (postgres.ControlData, error)
	DataDirEmpty(ctx context.Context) (bool, error)
	BaseBackup(ctx context.Context, primary postgres.Primary, slot string, overwrite bool) error
	Follow(ctx context.Context, primary postgres.Primary, slot string) error
	Rejoin(ctx context.Context, primary postgres.Primary, slot string) (postgres.RejoinMethod, error)
	EnsureSlot(ctx context.Context, slot string) error
	SetSynchronous(ctx context.Context, standbySlot string) error
	// LogSequences writes the value of every sequence of the Synapse
	// database to the WAL, unchanged, and returns how many it wrote of how
	// many (D38).
	LogSequences(ctx context.Context) (logged, total int, err error)
	CheckPrereqs(ctx context.Context, opts postgres.CheckOptions) (postgres.Prereqs, error)
	ApplyPrereqs(ctx context.Context, p postgres.Prereqs) (bool, error)
	EnsureReplicationRole(ctx context.Context) error
	// ProbeRecovery takes one fresh look, outside any session, at whether
	// the server could be accepting writes (the auto-mode watchdog, D21).
	ProbeRecovery(ctx context.Context) (postgres.Recovery, string, error)
}

// Syncer pushes files to the peer.
type Syncer interface {
	Cycle(ctx context.Context) error
	Status() filesync.Status
}

// PeerClient talks to the other node's agent.
type PeerClient interface {
	State(ctx context.Context) (api.NodeState, error)
	Demote(ctx context.Context, req api.DemoteRequest) (api.NodeState, error)
	Join(ctx context.Context, req api.JoinRequest) (api.JoinResponse, error)
	SwitchoverPromote(ctx context.Context, req api.SwitchoverPromoteRequest) (api.NodeState, error)
	// LastContact is when the peer last answered at all.
	LastContact() time.Time
}

// Credentials manage the sync key pair and the trust between the two
// nodes' sync endpoints.
type Credentials interface {
	// EnsureKeyPair creates this node's sync key pair if it does not exist
	// and returns the public key in authorized_keys form.
	EnsureKeyPair() (string, error)
	// HostKey returns this node's sync sidecar public host key, or "" when
	// it is not known.
	HostKey() (string, error)
	// InstallPeer authorizes the peer's sync key on this node's sidecar
	// and pins the peer sidecar's host key.
	InstallPeer(ctx context.Context, p PeerInfo) error
	// EnsureSentinel marks the local sync root as mounted.
	EnsureSentinel() error
}

// PatroniClient is the local Patroni, as the auto loop uses it.
type PatroniClient interface {
	// Leader is GET /leader: the lock answer with the role and state it
	// goes with, in one request (D23).
	Leader(ctx context.Context) (patroni.LeaderAnswer, error)
	Cluster(ctx context.Context) (patroni.Cluster, error)
	Config(ctx context.Context) (patroni.DynamicConfig, error)
	PatchConfig(ctx context.Context, patch map[string]any) error
	Switchover(ctx context.Context, leader, candidate string) error
	Failover(ctx context.Context, candidate string) error
	Reinitialize(ctx context.Context, force bool) error
}

// EtcdClient is the coordination store, as the agent uses it.
type EtcdClient interface {
	Get(ctx context.Context, key string) (value []byte, modRevision int64, found bool, err error)
	PutIfRevision(ctx context.Context, key string, value []byte, modRevision int64) (bool, error)
	// PutIf writes key in one transaction if every compare holds; PutIfAt
	// also returns the answer's header (the new revision).
	PutIf(ctx context.Context, key string, value []byte, compares ...etcdgw.Compare) (bool, error)
	PutIfAt(ctx context.Context, key string, value []byte, compares ...etcdgw.Compare) (bool, etcdgw.Header, error)
	// GetKeysAt reads several keys in one linearizable transaction, with the
	// answer's header (the etcd cluster's ID).
	GetKeysAt(ctx context.Context, keys ...string) (map[string]etcdgw.KV, etcdgw.Header, error)
	// SetCluster makes the client take answers from that etcd cluster only
	// (0: any); see etcdgw.ClusterMismatchError.
	SetCluster(id uint64)
	// LeaseTimeToLive is a lease's remaining life in whole seconds, -1 when
	// it has expired.
	LeaseTimeToLive(ctx context.Context, id int64) (int64, error)
	// DeleteIf deletes key in one transaction if every compare holds.
	DeleteIf(ctx context.Context, key string, compares ...etcdgw.Compare) (bool, error)
	Status(ctx context.Context) []etcdgw.EndpointStatus
}

// The real implementations satisfy the interfaces.
var (
	_ Leadership     = (*leadership.Manual)(nil)
	_ Gate           = (*synapse.Gate)(nil)
	_ Postgres       = (*postgres.Manager)(nil)
	_ WALPositioner  = (*postgres.Manager)(nil)
	_ ShutdownCutter = (*postgres.Manager)(nil)
	_ Syncer         = (*filesync.Syncer)(nil)
	_ PeerClient     = (*api.PeerClient)(nil)
	_ PeerClient     = (*apiPeer)(nil)
	_ PatroniClient  = (*patroni.Client)(nil)
	_ EtcdClient     = (*etcdgw.Client)(nil)
)

// apiPeer is the production PeerClient. Reads use a short timeout; requests
// that make the peer do work (stop containers, promote a database) use a
// longer one.
type apiPeer struct {
	quick, slow *api.PeerClient
}

// NewAPIPeer returns a PeerClient for the peer API at address.
func NewAPIPeer(address, token string, timeout, operationTimeout time.Duration) PeerClient {
	return &apiPeer{
		quick: api.NewPeerClient(address, token, timeout),
		slow:  api.NewPeerClient(address, token, operationTimeout),
	}
}

func (p *apiPeer) State(ctx context.Context) (api.NodeState, error) { return p.quick.State(ctx) }

func (p *apiPeer) Demote(ctx context.Context, req api.DemoteRequest) (api.NodeState, error) {
	return p.slow.Demote(ctx, req)
}

func (p *apiPeer) Join(ctx context.Context, req api.JoinRequest) (api.JoinResponse, error) {
	return p.slow.Join(ctx, req)
}

func (p *apiPeer) SwitchoverPromote(ctx context.Context, req api.SwitchoverPromoteRequest) (api.NodeState, error) {
	return p.slow.SwitchoverPromote(ctx, req)
}

func (p *apiPeer) LastContact() time.Time {
	a, b := p.quick.LastContact(), p.slow.LastContact()
	if b.After(a) {
		return b
	}
	return a
}
