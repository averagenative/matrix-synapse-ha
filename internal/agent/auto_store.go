package agent

// The store's identity (design D24).
//
// Everything auto mode knows about who leads lives in etcd: Patroni's leader
// key, its history, the initialize key, and synha's leader record. When etcd
// loses its data and comes back empty (recreated, reset, or restored from an
// older backup), running Patroni processes do not stop: they log "Etcd
// Cluster ID changed", race for the lock in the empty store, and the winner
// promotes itself within seconds, chosen by the race, possibly the replica
// that lags. Nothing in an empty store tells the agent that this happened.
// So the agent remembers which store it confirmed, and when the store it
// reads is not that store any more it holds it as LOST:
//
//   - the etcd cluster ID changed: a majority of the configured members
//     answer for another cluster (etcd keeps its cluster ID for life,
//     through member replace and rejoin, so only a recreated cluster has a
//     new one; one member that answers for another cluster is reported and
//     skipped, not taken for the store);
//   - or the store with the same ID holds no leader record, or an older one,
//     although this node knows that an epoch above it existed in it (Seen):
//     the data is gone or was restored from an older backup;
//   - or a read begun after an earlier read ended shows the leader record at
//     a lower revision than that one did (SeenRev, D34): the store went back
//     in time, so its revisions are reused, and a compare-and-swap sent
//     before (a write whose answer was lost) can land over a record it was
//     not decided on. A record's revision never goes down otherwise: reads
//     are linearizable, and deletes, compaction, defragmentation and member
//     replacement do not lower it.
//
// A node that has not yet confirmed a store (first bring-up, an upgraded
// state file, a migrated node: no ID, nothing seen) learns the ID from its
// first successful read and is not affected.
//
// Held as lost, the node ends its lease and stops Synapse, never claims or
// releases the record, refuses switchover, promote and rejoin, and stops its
// Postgres container (Patroni with it) and keeps it stopped: a running
// Patroni must not promote this node in the empty store, and one that
// already did is stopped before it takes more writes. It stays so, across
// agent restarts, until an operator who has restored the cluster (runbook
// "Restore after losing etcd entirely") acknowledges the store it reads now
// (AcceptStore); the acknowledgement also raises the epoch floor to the
// highest any data node knew, so that the epoch continues above both nodes'
// history.
//
// Why holding Postgres down cannot cause a total outage that a correct
// cluster would have avoided:
//   - A cluster ID change counts only when a majority of the configured
//     members answer for the same other cluster. Then the store this node
//     confirmed has lost its quorum for good: its data is gone. A
//     linearizable read that shows the record gone or older comes from the
//     confirmed cluster's quorum: its data is gone or rolled back. Either
//     way Patroni's leader key, its history (the last leader's position,
//     which its lag check needs) and the initialize key went with it, and
//     every data node that reads the store sees the same. What Patroni then
//     does is a race without history: which node becomes primary is not
//     decided by which has the newest data. D25 already makes the restart
//     of a cluster after such a loss an operator's decision (`bootstrap
//     restore`); a correct cluster is down until then, or runs on a
//     database the race chose. Holding Postgres down only removes the
//     second outcome.
//   - A member that answers for another cluster while a majority still
//     answers for the confirmed one (an operator's `member reset` on one
//     member, a stray etcd) is skipped by the client and reported; it does
//     not hold anything down. A partition, an etcd without quorum and a slow
//     store are failed reads, handled by the lease and the watchdog as
//     before; they never make a store lost.
//   - It acts only on the node that reads the lost store. A node that cannot
//     read the store at all cannot serve either.
//   - The one case a correct cluster could ride out is a store that comes
//     back empty while the old primary is still a primary (before Patroni's
//     own demote, about 23 s after the loss): its Patroni would take the
//     empty store's lock again. Recreating every etcd member's data that
//     fast is not a realistic failure, and even then nothing in the store
//     shows that the node that took the lock is the one that was primary.
//
// Not covered: a node whose state has confirmed no store yet (no ID, no
// epoch seen) does not know that a store was lost; it claims over an empty
// store as in a first bring-up (with the claim's wait when it has confirmed
// an epoch before).

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// postgresLostStop is how long Postgres gets to stop when the store is lost.
const postgresLostStop = 10 * time.Second

// errStoreLost marks a read of a store that this node holds as lost.
var errStoreLost = errors.New("the coordination store is held as lost")

// storeLostWhy says why this node holds the store as lost, or "": the
// serving machine keeps it (it is what MayRun consults).
func (a *Agent) storeLostWhy() string {
	if a.am == nil || a.am.witness {
		return ""
	}
	return a.serveState().Lost()
}

// acceptedCluster is the etcd cluster ID this node confirmed, 0 when none.
func (a *Agent) acceptedCluster() uint64 {
	a.am.mu.Lock()
	s := a.am.disk.EtcdCluster
	a.am.mu.Unlock()
	id, _ := strconv.ParseUint(s, 10, 64)
	return id
}

// storeIdentity checks a successful read against the store this node
// confirmed: it learns the cluster ID on the first one, and holds the store
// as lost when the record is gone or older than an epoch known to exist.
func (a *Agent) storeIdentity(sv *storeView, h etcdgw.Header) {
	am := a.am
	if am.witness || h.ClusterID == 0 {
		return
	}
	am.mu.Lock()
	acc, seen, seenRev, seenRevAt := am.disk.EtcdCluster, am.disk.Seen, am.disk.SeenRev, am.seenRevAt
	am.mu.Unlock()
	id := strconv.FormatUint(h.ClusterID, 10)
	if acc == "" {
		// Not waited for (G5): the read returns without the disk.
		a.autoNote(func(s *autoStateDisk) { s.EtcdCluster = id })
		a.log.Info("confirmed the coordination store", "etcd_cluster_id", id)
	} else if acc != id {
		// SetCluster keeps other clusters' answers out; this is a safety net.
		a.storeLost(fmt.Sprintf("etcd answers as cluster %s, not %s, the cluster this node confirmed", id, acc))
		sv.err = errStoreLost
		return
	}
	switch {
	case seen != 0 && !sv.recFound:
		a.storeLost(fmt.Sprintf("the store holds no leader record, although this node knows that epoch %d existed in it: "+
			"etcd lost its data, or was restored from an older backup", seen))
		sv.err = errStoreLost
	case seen != 0 && sv.recFound && sv.recErr == nil && sv.rec.Epoch < seen:
		a.storeLost(fmt.Sprintf("the store's leader record is at epoch %d, although this node knows that epoch %d existed in it: "+
			"etcd was restored from an older backup", sv.rec.Epoch, seen))
		sv.err = errStoreLost
	case sv.recFound && sv.recRev < seenRev && sv.at.After(seenRevAt):
		// Only a read begun after the one that showed seenRev ended: one
		// that overlapped it may be from before that revision.
		a.storeLost(fmt.Sprintf("the store's leader record is at revision %d, although this node read it at revision %d: "+
			"etcd was restored from a backup or lost writes it had acknowledged, and reuses revisions", sv.recRev, seenRev))
		sv.err = errStoreLost
	}
	if sv.err == nil && sv.recFound && sv.recRev > seenRev {
		ended := a.now()
		am.mu.Lock()
		if sv.recRev > am.disk.SeenRev {
			am.seenRevAt = ended
		}
		am.mu.Unlock()
		a.autoNote(func(s *autoStateDisk) { s.SeenRev = max(s.SeenRev, sv.recRev) })
	}
}

// clusterChanged runs when no endpoint answered for the confirmed cluster
// and one answered for another: the store is lost when a majority of the
// configured members answer for that other cluster. Otherwise the members
// that do are reported, and the read counts as failed.
func (a *Agent) clusterChanged(ctx context.Context, ec EtcdClient, mm *etcdgw.ClusterMismatchError) {
	sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	sts := ec.Status(sctx)
	cancel()
	other, mine := 0, 0
	for _, st := range sts {
		switch {
		case !st.Reachable:
		case st.ClusterID == mm.Got:
			other++
		case st.ClusterID == mm.Want:
			mine++
		}
	}
	if len(sts) > 0 && other > len(sts)/2 {
		a.storeLost(fmt.Sprintf("%d of the %d etcd members answer as cluster %d, not %d, the cluster this node confirmed: "+
			"etcd was recreated, and the store's data is gone", other, len(sts), mm.Got, mm.Want))
		return
	}
	a.warn.set(wAutoStoreOther, fmt.Sprintf("%d of the %d etcd members answer as cluster %d, not %d, the cluster this node confirmed "+
		"(%d answer for it): a member that lost its data and was started as a new cluster? Its answers are not used; "+
		"see `synha auto check`", other, len(sts), mm.Got, mm.Want, mine))
}

// storeLost holds the store as lost, from now and across agent restarts:
// the machine records it, persists it, and ends serving at once.
func (a *Agent) storeLost(why string) {
	if a.storeLostWhy() == "" {
		a.log.Error("THE COORDINATION STORE IS LOST: Synapse and Postgres are stopped here and kept stopped until an operator "+
			"restores the cluster and acknowledges the new store", "reason", why)
	}
	a.serveStep(context.Background(), serve.StoreLost{Why: why})
	a.warn.set(wAutoStoreLost, storeLostMessage(a.storeLostWhy()))
}

func storeLostMessage(why string) string {
	return "the coordination store is held as lost (" + why + "). Synapse and the Postgres container are kept stopped on this " +
		"node, and no epoch is claimed, until the cluster is restored as the runbook \"Restore after losing etcd entirely\" says " +
		"and the new store is acknowledged (`synha auto accept-store`)"
}

// autoStoreLost is a tick on a node that holds the store as lost: nothing
// serves, nothing is claimed or released, and Postgres is kept stopped.
func (a *Agent) autoStoreLost(ctx context.Context, why string) error {
	a.setRole(autoRoleUnknown, "the coordination store is held as lost: "+why)
	a.cancelSync()
	gst, gerr := a.autoStopAndWithdraw(ctx, "the coordination store is held as lost: "+why)
	a.synapseWarnings(gst, gerr)
	a.warn.clear(wAutoWait)
	a.warn.set(wAutoStoreLost, storeLostMessage(why))
	a.holdPostgresDown(ctx, "poll")
	if gerr != nil {
		return fmt.Errorf("stop Synapse: %w", gerr)
	}
	return nil
}

// holdPostgresDown stops the Postgres container, Patroni with it, while the
// store is held as lost, and keeps the watchdog from starting it again. The
// guard does not wait for a check the tick is running.
func (a *Agent) holdPostgresDown(ctx context.Context, from string) {
	am := a.am
	if from == "guard" {
		if !am.fenceMu.TryLock() {
			return
		}
	} else {
		am.fenceMu.Lock()
	}
	defer am.fenceMu.Unlock()
	am.mu.Lock()
	am.fenceRestartPending = false
	am.mu.Unlock()
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postgresLostStop+20*time.Second)
	defer cancel()
	ct, err := a.eng.Find(fctx, a.postgresRef)
	if err != nil {
		a.log.Error("the coordination store is lost, but the Postgres container cannot be found to stop it", "error", err)
		return
	}
	if !ct.Running {
		return
	}
	a.log.Error("STOPPING POSTGRES: the coordination store is lost, and a running Patroni would promote this node in the empty "+
		"store; the container is kept stopped until the new store is acknowledged", "by", from)
	a.autoNote(func(s *autoStateDisk) { s.PostgresHeldDown, s.PostgresRestartPending = true, false })
	if err := a.stopContainer(fctx, ct.ID, postgresLostStop); err != nil {
		a.log.Error("could not stop the Postgres container although the coordination store is lost; trying again", "error", err)
		a.warn.set(wAutoFence, "the Postgres container could not be stopped although the coordination store is lost: "+err.Error())
		return
	}
	a.log.Warn("stopped the Postgres container: the coordination store is lost")
}

// AcceptStoreRequest acknowledges the store etcd holds now, after a restore.
type AcceptStoreRequest struct {
	// ClusterID is the etcd cluster ID (decimal) the operator accepts, as
	// etcd reports it now.
	ClusterID string `json:"cluster_id"`
	// EpochFloor is the highest epoch any data node has known (the other
	// data node's floor, from its status); the next epoch claimed here is
	// above it and above this node's own.
	EpochFloor uint64 `json:"epoch_floor,omitempty"`
}

// AcceptStoreResult is what the acknowledgement changed.
type AcceptStoreResult struct {
	ClusterID         string `json:"cluster_id"`
	PreviousClusterID string `json:"previous_cluster_id,omitempty"`
	// WasLost is why the store had been held as lost; empty when it was not.
	WasLost    string `json:"was_lost,omitempty"`
	EpochFloor uint64 `json:"epoch_floor"`
	// PostgresHeldDown: the agent had stopped the Postgres container; it
	// does not start it again, the runbook does.
	PostgresHeldDown bool   `json:"postgres_held_down,omitempty"`
	Message          string `json:"message"`
}

// AcceptStore is the operator's acknowledgement of the store etcd holds now
// (after a restore, or a recreated etcd): this node confirms it, forgets the
// epochs it knew in the old one, raises its epoch floor to req.EpochFloor,
// and no longer holds the store as lost. It refuses unless etcd answers
// with a linearizable read as the cluster named. Postgres is not started.
func (a *Agent) AcceptStore(ctx context.Context, req AcceptStoreRequest) (AcceptStoreResult, error) {
	var res AcceptStoreResult
	if a.am == nil || a.am.witness {
		return res, refuse("only a data node in auto mode confirms a coordination store")
	}
	id, err := strconv.ParseUint(req.ClusterID, 10, 64)
	if err != nil || id == 0 {
		return res, refuse("cluster_id must be the etcd cluster ID as a decimal number, as etcd reports it")
	}
	if err := a.acquire(ctx, "accept-store"); err != nil {
		return res, err
	}
	defer a.release()
	_, ec, err := a.autoClients()
	if err != nil {
		return res, refuse("the cluster material is not usable: %v", err)
	}
	am := a.am
	prev := a.acceptedCluster()
	am.mu.Lock()
	am.accepting = true
	am.mu.Unlock()
	defer func() {
		am.mu.Lock()
		am.accepting = false
		am.mu.Unlock()
	}()
	ec.SetCluster(id)
	rctx, cancel := context.WithTimeout(ctx, a.storeBudget())
	kvs, _, err := ec.GetKeysAt(rctx, leaderKey(a.cfg.Auto.Cluster))
	cancel()
	if err != nil {
		ec.SetCluster(prev)
		return res, refuse("etcd cannot be read as cluster %s (%v); nothing was changed", req.ClusterID, err)
	}
	var seen uint64
	var seenRev int64
	if kv, ok := kvs[leaderKey(a.cfg.Auto.Cluster)]; ok {
		seenRev = kv.ModRevision
		if rec, err := parseLeaderRecord(kv.Value); err == nil {
			seen = rec.Epoch
		}
	}
	readAt := a.now()
	res.WasLost = a.storeLostWhy()
	am.mu.Lock()
	res.PostgresHeldDown = am.disk.PostgresHeldDown
	am.mu.Unlock()
	if err := a.autoSave(func(s *autoStateDisk) {
		s.EtcdCluster, s.Seen, s.SeenRev, s.PostgresHeldDown = req.ClusterID, seen, seenRev, false
		// The reservation's revisions start again with the store's.
		s.TimelineCounterRev = 0
	}); err != nil {
		ec.SetCluster(prev)
		return res, fmt.Errorf("the acknowledgement could not be written to the local state file: %w", err)
	}
	am.mu.Lock()
	am.seenRevAt = readAt
	am.mu.Unlock()
	// The machine: no longer lost, the floor raised, and a record known to
	// have existed (the first claim waits).
	a.serveStep(ctx, serve.StoreAccepted{Floor: req.EpochFloor})
	res.EpochFloor = a.serveState().Floor()
	a.warn.clear(wAutoStoreLost)
	a.warn.clear(wAutoStoreOther)
	res.ClusterID = req.ClusterID
	if prev != 0 && prev != id {
		res.PreviousClusterID = strconv.FormatUint(prev, 10)
	}
	switch {
	case res.WasLost != "":
		res.Message = fmt.Sprintf("this node confirms etcd cluster %s; the next epoch claimed here is above %d", req.ClusterID, res.EpochFloor)
	default:
		res.Message = fmt.Sprintf("the store was not held as lost; this node confirms etcd cluster %s, epoch floor %d", req.ClusterID, res.EpochFloor)
	}
	if res.PostgresHeldDown {
		res.Message += "; the Postgres container, which the agent stopped, is not started again by it: start it as the runbook says"
	}
	a.log.Warn("the coordination store was acknowledged", "etcd_cluster_id", req.ClusterID, "previous", res.PreviousClusterID,
		"was_lost", res.WasLost, "epoch_floor", res.EpochFloor)
	return res, nil
}
