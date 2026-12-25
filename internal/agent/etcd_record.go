package agent

import (
	"context"
	"encoding/json"
	"errors"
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
//   - On a data node, whether its Patroni container reserves timeline numbers
//     (design D45), in the node record, and the raise of the reservation. The
//     loop looks at the container on every tick and runs a round when that
//     changed, so the record follows a bring-up (the first round can come
//     before the container exists) or an upgrade within a tick, not 5
//     minutes later.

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
	// TimelineHook is auto.TimelineHookState of the node's Patroni container
	// (data nodes; "" on a witness or when the container was not found).
	TimelineHook string `json:"timeline_hook,omitempty"`
	// Led is the timeline the node last led on, and TimelineHold its hold
	// for a timeline collision (D45, auto_tlhold.go). The node's pre_promote
	// hook (synha_timeline.py) refuses a promotion while timeline_hold is
	// set.
	Led          *auto.TimelineLed  `json:"led,omitempty"`
	TimelineHold *auto.TimelineHold `json:"timeline_hold,omitempty"`
	// PromoteAccepted is the operator's acceptance of a promotion over
	// another node's newer timeline reservation (D49): the pre_promote hook
	// reads it as "promote_accepted".
	PromoteAccepted *auto.PromoteAcceptance `json:"promote_accepted,omitempty"`
}

// nodeRecord is the record this node publishes now.
func (a *Agent) nodeRecord(started time.Time, hook string) NodeRecord {
	cfg := a.cfg
	rec := NodeRecord{Node: cfg.NodeID, Mode: cfg.Mode, Version: version.Version, Commit: version.Commit, Started: started, Updated: time.Now().UTC()}
	if a.am != nil && !a.am.witness {
		rec.TimelineHook = hook
		rec.Led, rec.TimelineHold = a.tlPublished()
		rec.PromoteAccepted = a.promoteAccepted()
	}
	return rec
}

// publishNodeRecord puts this node's record through the auto loop's store
// client, at once: a hold must be in the record before anything starts the
// Postgres container (auto_tlhold.go). Until the housekeeping loop ran once,
// the record carries this process's start time and no hook state; the
// loop's next round sets them.
func (a *Agent) publishNodeRecord(ctx context.Context) error {
	a.am.mu.Lock()
	ec := a.am.etcd
	a.am.mu.Unlock()
	if ec == nil {
		return errors.New("the cluster material is not loaded")
	}
	// Held across the build and the put, here and in housekeepOnce: the
	// puts land in the order the records were built, so an older build
	// never overwrites a hold.
	a.nodeRec.Lock()
	defer a.nodeRec.Unlock()
	started, hook := a.nodeRec.started, a.nodeRec.hook
	if started.IsZero() {
		started = a.am.procStart.UTC()
	}
	b, _ := json.Marshal(a.nodeRecord(started, hook))
	pctx, cancel := context.WithTimeout(ctx, a.storeBudget())
	defer cancel()
	_, err := ec.PutIf(pctx, NodeRecordPrefix(a.cfg.Auto.Cluster)+a.cfg.NodeID, b)
	return err
}

const (
	housekeepingFirst    = 15 * time.Second
	housekeepingInterval = 5 * time.Minute
	housekeepingTimeout  = 10 * time.Second
	// housekeepingUnsealed is how often the local etcd state is looked at:
	// a round runs at once when it is not sealed. After a bootstrap or a
	// `member rejoin` the state lists the whole cluster, and a member that
	// lost its data again before the seal would rejoin under its identity
	// with an empty log.
	housekeepingUnsealed = 15 * time.Second
)

// etcdHousekeeping runs until ctx ends.
func (a *Agent) etcdHousekeeping(ctx context.Context) {
	started := time.Now().UTC()
	t := time.NewTimer(housekeepingFirst)
	defer t.Stop()
	var last time.Time
	var hw hookWatch
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		now := time.Now()
		due := a.housekeepSoon.Swap(false) || housekeepingDue(a.cfg, last, now)
		if hook, run := a.housekeepingTick(ctx, &hw, due); run {
			a.housekeepOnce(ctx, started, hook)
			last = now
		}
		t.Reset(housekeepingUnsealed)
	}
}

// housekeepingDue reports whether a housekeeping round is due: every
// housekeepingInterval, and at once while this member's etcd state is not
// sealed, so that a repaired member is sealed seconds after it joined, not
// minutes. Looking costs one read of the local state file.
func housekeepingDue(cfg config.Config, last, now time.Time) bool {
	if last.IsZero() || now.Sub(last) >= housekeepingInterval {
		return true
	}
	st, err := auto.LoadEtcdState(cfg.Auto.Dir)
	return err == nil && !auto.EtcdStateSealed(cfg, st)
}

// housekeepOnce runs one round; hook is the timeline hook state a data node
// publishes (housekeepingTick).
func (a *Agent) housekeepOnce(ctx context.Context, started time.Time, hook string) {
	cfg := a.cfg
	rt, err := auto.LoadRuntime(cfg.Auto.Dir)
	if err != nil {
		return // the loops report missing material
	}
	cctx, cancel := context.WithTimeout(ctx, housekeepingTimeout)
	defer cancel()
	cl := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, housekeepingTimeout/2)

	a.nodeRec.Lock()
	a.nodeRec.started, a.nodeRec.hook = started, hook
	b, _ := json.Marshal(a.nodeRecord(started, hook))
	if err := cl.Put(cctx, NodeRecordPrefix(cfg.Auto.Cluster)+cfg.NodeID, b); err != nil {
		a.log.Debug("could not publish the node record", "error", err)
	}
	a.nodeRec.Unlock()
	if !a.am.witness {
		a.raiseTimelineReservation(cctx, cl)
	}

	if err := RecordEtcdBootstrap(cctx, cfg, cl, time.Now()); err != nil {
		a.log.Warn("could not record that this etcd member has bootstrapped", "error", err)
	}
	if removed, err := ClearSpentDesignation(cctx, cfg, cl); err != nil {
		a.log.Debug("could not check the bootstrap designation", "error", err)
	} else if removed {
		a.log.Info("removed the bootstrap designation: the cluster exists in etcd")
	}
}

// ClearSpentDesignation removes the bootstrap designation once it is spent:
// etcd holds the cluster's initialize key with a valid system identifier,
// and, for an unexpired restore designation, Patroni's leader key names the
// designated node. Until then the start guard of the other data node waits
// for that leader key (synha-guard.py, restore_wait), so the restore
// designation must outlive the initialize key, which the designated node's
// Patroni writes before its crash recovery and before it takes the lock.
// Left in place once spent, a designation would be one more thing that could
// matter if the initialize key were ever removed. The delete is one
// transaction that also checks that the designation, the initialize key and
// (for a restore) the leader key are as read. removed reports whether it
// deleted one.
func ClearSpentDesignation(ctx context.Context, cfg config.Config, cl *etcdgw.Client) (removed bool, err error) {
	initKey, desigKey := auto.InitializeKey(cfg.Auto.Cluster), auto.BootstrapKey(cfg.Auto.Cluster)
	v, initRev, found, err := cl.Get(ctx, initKey)
	if err != nil || !found || !auto.ValidSysID(string(v)) {
		return false, err
	}
	dv, desigRev, found, err := cl.Get(ctx, desigKey)
	if err != nil || !found {
		return false, err
	}
	revs := map[string]int64{desigKey: desigRev, initKey: initRev}
	if d, perr := auto.ParseDesignation(dv); perr == nil && d.Mode == auto.DesignateRestore && !d.Expired(time.Now()) {
		leaderKey := auto.PatroniLeaderKey(cfg.Auto.Cluster)
		lv, leaderRev, found, err := cl.Get(ctx, leaderKey)
		if err != nil || !found || string(lv) != d.Node {
			return false, err
		}
		revs[leaderKey] = leaderRev
	}
	return cl.DeleteIfModRevisions(ctx, desigKey, revs)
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
