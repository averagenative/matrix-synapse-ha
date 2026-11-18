package agent

import (
	"context"
	"encoding/json"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// Housekeeping in etcd that the auto and witness loops leave alone:
//
//   - The node record /synha/<cluster>/nodes/<node_id> with this node's synha
//     version, so `synha auto check` on any node can compare versions,
//     the witness's included (it serves no API).
//   - Once this member's etcd has been seen in a cluster with quorum, the
//     etcd state is sealed and etcd.env rendered again (auto.SealEtcdState).
//     Then a member that lost its data cannot start at all: neither bootstrap
//     a fresh, empty cluster together with another member that lost its data,
//     nor rejoin the running cluster under its old identity. It starts again
//     only after `synha auto member replace` and `synha auto member rejoin`.

// NodeRecordPrefix is the prefix of the node records of cluster.
func NodeRecordPrefix(cluster string) string { return "/synha/" + cluster + "/nodes/" }

// NodeRecord is what each agent publishes about itself.
type NodeRecord struct {
	Node    string    `json:"node"`
	Mode    string    `json:"mode"`
	Version string    `json:"version"`
	Commit  string    `json:"commit,omitempty"`
	Started time.Time `json:"started"`
	Updated time.Time `json:"updated"`
}

const (
	housekeepingFirst    = 15 * time.Second
	housekeepingInterval = 5 * time.Minute
	housekeepingTimeout  = 10 * time.Second
)

// etcdHousekeeping runs until ctx ends.
func (a *Agent) etcdHousekeeping(ctx context.Context) {
	started := time.Now().UTC()
	t := time.NewTimer(housekeepingFirst)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		a.housekeepOnce(ctx, started)
		t.Reset(housekeepingInterval)
	}
}

func (a *Agent) housekeepOnce(ctx context.Context, started time.Time) {
	cfg := a.cfg
	rt, err := auto.LoadRuntime(cfg.Auto.Dir)
	if err != nil {
		return // the loops report missing material
	}
	cctx, cancel := context.WithTimeout(ctx, housekeepingTimeout)
	defer cancel()
	cl := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, housekeepingTimeout/2)

	rec := NodeRecord{Node: cfg.NodeID, Mode: cfg.Mode, Version: version.Version, Commit: version.Commit, Started: started, Updated: time.Now().UTC()}
	b, _ := json.Marshal(rec)
	if err := cl.Put(cctx, NodeRecordPrefix(cfg.Auto.Cluster)+cfg.NodeID, b); err != nil {
		a.log.Debug("could not publish the node record", "error", err)
	}

	if err := RecordEtcdBootstrap(cctx, cfg, cl, time.Now()); err != nil {
		a.log.Warn("could not record that this etcd member has bootstrapped", "error", err)
	}
}

// RecordEtcdBootstrap seals this member's etcd state once its etcd is a
// started member (its name is in the member list) of a cluster with quorum:
// initial-cluster-state existing with an initial cluster of this member
// alone (auto.SealEtcdState), and renders etcd.env again. It does nothing
// when the state is sealed already.
func RecordEtcdBootstrap(ctx context.Context, cfg config.Config, cl *etcdgw.Client, now time.Time) error {
	st, err := auto.LoadEtcdState(cfg.Auto.Dir)
	if err != nil || auto.EtcdStateSealed(cfg, st) {
		return err
	}
	details := cl.StatusDetails(ctx)
	statuses := make([]etcdgw.EndpointStatus, len(details))
	clusterID := ""
	for i, d := range details {
		statuses[i] = d.EndpointStatus
		if d.Reachable && d.Endpoint == selfEndpoint(cfg) {
			clusterID = d.ClusterID
		}
	}
	if !etcdgw.Summarise(statuses).HasQuorum || clusterID == "" {
		return nil
	}
	members, merr := cl.Members(ctx)
	if merr != nil {
		return nil //nolint:nilerr // not decidable now; the next round tries again
	}
	if !slices.ContainsFunc(members, func(m etcdgw.Member) bool { return m.Name == cfg.NodeID }) {
		return nil
	}
	st = auto.SealEtcdState(cfg, st)
	st.ClusterID, st.Bootstrapped = clusterID, now.UTC().Truncate(time.Second)
	if err := auto.SaveEtcdState(cfg.Auto.Dir, st); err != nil {
		return err
	}
	env, err := auto.EtcdEnv(cfg)
	if err != nil {
		return err
	}
	return auto.WriteFile(auto.Path(cfg.Auto.Dir, auto.FileEtcdEnv), env, 0o644)
}

// selfEndpoint is this member's etcd client URL as EtcdEndpoints lists it.
func selfEndpoint(cfg config.Config) string {
	m, ok := cfg.Self()
	if !ok {
		return ""
	}
	return "https://" + net.JoinHostPort(m.Address, strconv.Itoa(cfg.Auto.Etcd.ClientPort))
}
