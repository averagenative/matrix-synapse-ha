package agent

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// autoStatusTimeout bounds the questions status asks in auto and witness
// modes; they are asked in parallel. Status waits for its reads to the end;
// the probes of the members and the peer need not be waited for that long
// (D56, auto_status_probes.go).
const autoStatusTimeout = 5 * time.Second

// AutoStatus is the part of status that exists only in auto and witness
// modes.
type AutoStatus struct {
	Mode    string `json:"mode"`
	Cluster string `json:"cluster"`
	// MaterialError says why the cluster material cannot be used.
	MaterialError string `json:"material_error,omitempty"`
	// Epoch is this data node's epoch as the auto loop holds it.
	Epoch *AutoEpochStatus `json:"epoch,omitempty"`
	// Etcd is every member's etcd endpoint, as it answers itself.
	Etcd   []EtcdMemberStatus `json:"etcd,omitempty"`
	Quorum *QuorumStatus      `json:"quorum,omitempty"`
	// EtcdLeader is where etcd's leadership is and, on a data node, what
	// the placement makes of it (D43).
	EtcdLeader *EtcdLeaderStatus `json:"etcd_leader,omitempty"`
	// LeaderRecord is synha's leader record (node and epoch) in the store.
	LeaderRecord      *LeaderRecordStatus `json:"leader_record,omitempty"`
	LeaderRecordError string              `json:"leader_record_error,omitempty"`
	// LockHolder is the member holding Patroni's leader lock, read from the
	// store; empty when no member holds it or it could not be read.
	LockHolder      string `json:"lock_holder,omitempty"`
	LockHolderError string `json:"lock_holder_error,omitempty"`
	// Patroni is this data node's Patroni and its view of the cluster.
	Patroni *PatroniStatus `json:"patroni,omitempty"`
	// PromotionWithheld explains, when no member holds the leader lock
	// while a replica exists, that automatic promotion is being withheld.
	PromotionWithheld string `json:"promotion_withheld,omitempty"`
	// Lease is this data node's serving lease (D20).
	Lease *LeaseStatus `json:"lease,omitempty"`
	// StoreReads is how long this node's reads of the store took in the
	// last minute, against their budget (design.md, D35).
	StoreReads *StoreReadStatus `json:"store_reads,omitempty"`
	// Fence is the database watchdog (D21).
	Fence *PostgresFenceStatus `json:"fence,omitempty"`
	// PatroniConfig is the check of Patroni's dynamic configuration (D22).
	PatroniConfig *PatroniConfigStatus `json:"patroni_config,omitempty"`
	// EtcdClusterID is the etcd cluster this data node confirmed, and
	// StoreLost why it holds the store as lost (auto_store.go).
	EtcdClusterID string `json:"etcd_cluster_id,omitempty"`
	StoreLost     string `json:"store_lost,omitempty"`
	// Lapse is this node's lapsed tenure while it is not resolved (D36).
	Lapse *LapseStatus `json:"lapse,omitempty"`
	// Timeline: timeline numbers (D45), on a data node.
	Timeline *TimelineStatus `json:"timeline,omitempty"`
	// Rejoin is a `synha rejoin` that has not completed, on a data node.
	Rejoin *RejoinStatus `json:"rejoin,omitempty"`
}

// RejoinStatus is a `synha rejoin` from its start until this node streams
// from the leader on the leader's timeline (auto_tlhold.go).
type RejoinStatus struct {
	Began time.Time `json:"began"`
	// Reinitialized is when Patroni accepted the reinitialization: it
	// copies the leader's database from then on.
	Reinitialized time.Time `json:"reinitialized,omitzero"`
	// Stalled: the copy has run for tlRejoinBound (problems say what to
	// do).
	Stalled bool `json:"stalled,omitempty"`
}

// LeaseStatus is the serving lease of a data node.
type LeaseStatus struct {
	// Epoch is the epoch the lease belongs to; 0 when there is none.
	Epoch uint64 `json:"epoch"`
	// Valid is whether Synapse may run under it now.
	Valid bool `json:"valid"`
	// Durations, as status renders them.
	Length       string `json:"length"`
	ConfirmedAgo string `json:"confirmed_ago,omitempty"`
	// StopIn is how long until the agent begins to stop Synapse unless the
	// record is confirmed again.
	StopIn  string `json:"stop_in,omitempty"`
	Revoked string `json:"revoked,omitempty"`
	// WaitLeft is the rest of a claim's wait before Synapse may start.
	WaitLeft string `json:"wait_left,omitempty"`
}

// AutoEpochStatus is a data node's epoch in auto mode.
type AutoEpochStatus struct {
	// Confirmed is whether the store holds this node's epoch in the current
	// leadership term; only then does it serve.
	Confirmed bool   `json:"confirmed"`
	Epoch     uint64 `json:"epoch"`
	Reason    string `json:"reason,omitempty"`
	// Floor is the epoch a new claim has to exceed.
	Floor uint64 `json:"floor"`
}

// EtcdMemberStatus is one etcd endpoint.
type EtcdMemberStatus struct {
	Endpoint string `json:"endpoint"`
	// Member is the node the endpoint belongs to, from auto.members.
	Member    string `json:"member,omitempty"`
	Reachable bool   `json:"reachable"`
	Error     string `json:"error,omitempty"`
	Leader    bool   `json:"leader,omitempty"`
	Version   string `json:"version,omitempty"`
	// NoAnswerWithin is set when status stopped waiting for this member's
	// probe before it ended: how long it waited (D56). Reachable is then
	// false, Error says so, and the member's previous probe had no answer
	// either.
	NoAnswerWithin string `json:"no_answer_within,omitempty"`
}

// EtcdLeaderStatus is etcd's leadership and its placement (D43).
type EtcdLeaderStatus struct {
	// Member is the node whose member leads, "" when no member that
	// answered leads; Term the highest raft term among the answers.
	Member string `json:"member,omitempty"`
	Term   uint64 `json:"term,omitempty"`
	// Placement is the placement's state on this node: off, not serving,
	// placed, waiting, moved, move failed, held, paused, backing off or
	// cannot place; empty on a witness. Why explains it, Target is the node
	// whose member should lead. Choice is auto.etcd.place_leader (standby,
	// serving or off) on a data node.
	Choice     string `json:"choice,omitempty"`
	Placement  string `json:"placement,omitempty"`
	Why        string `json:"why,omitempty"`
	Target     string `json:"target,omitempty"`
	LastMove   string `json:"last_move,omitempty"`
	LastError  string `json:"last_error,omitempty"`
	CheckedAgo string `json:"checked_ago,omitempty"`
}

// QuorumStatus summarises the etcd endpoints.
type QuorumStatus struct {
	Total     int  `json:"total"`
	Healthy   int  `json:"healthy"`
	HasQuorum bool `json:"has_quorum"`
	// Tolerates is how many more members may fail with quorum kept.
	Tolerates int `json:"tolerates"`
}

// LeaderRecordStatus is the leader record.
type LeaderRecordStatus struct {
	Node     string `json:"node"`
	Epoch    uint64 `json:"epoch"`
	Released bool   `json:"released,omitempty"`
}

// PatroniStatus is the local Patroni.
type PatroniStatus struct {
	URL       string `json:"url"`
	Reachable bool   `json:"reachable"`
	Error     string `json:"error,omitempty"`
	Name      string `json:"name,omitempty"`
	Role      string `json:"role,omitempty"`
	State     string `json:"state,omitempty"`
	Timeline  int64  `json:"timeline,omitempty"`
	// HoldsLock is whether Patroni reports this node holds the leader lock.
	HoldsLock bool `json:"holds_lock"`
	// LockHoldingPrimary is the auto loop's test: holds the lock, primary,
	// running.
	LockHoldingPrimary bool                  `json:"lock_holding_primary"`
	Paused             bool                  `json:"paused,omitempty"`
	PendingRestart     bool                  `json:"pending_restart,omitempty"`
	Members            []PatroniMemberStatus `json:"members,omitempty"`
	ClusterError       string                `json:"cluster_error,omitempty"`
	// Leader is the member Patroni's cluster view shows as leader.
	Leader string `json:"leader,omitempty"`
}

// PatroniMemberStatus is one member of Patroni's cluster view.
type PatroniMemberStatus struct {
	Name     string `json:"name"`
	Role     string `json:"role"`
	State    string `json:"state"`
	Timeline int64  `json:"timeline,omitempty"`
	// LagBytes is -1 when Patroni does not know it.
	LagBytes int64 `json:"lag_bytes"`
}

// autoFacts is what auto-mode problems are judged on.
type autoFacts struct {
	witness     bool
	materialErr error
	// view is Patroni's answer (data nodes).
	view       patroniView
	confirmed  bool
	epochWhy   string
	synRunning bool
	synHealthy bool
	// synProbe is the problem text of a Synapse that failed its last probe
	// and is still routable (unhealthyText); empty otherwise.
	synProbe string
	// synBackoff is the start back-off (D54) as an addition to a problem
	// that says Synapse is not running (startBackoffNote); empty otherwise.
	synBackoff string
	announced  bool
	// quorum is known when the endpoints were asked.
	quorumKnown bool
	quorum      etcdgw.Quorum
	// lockKnown is set when it is known whether any member holds the lock.
	lockKnown  bool
	lockHolder string
	// waitLeft is the rest of a claim's wait.
	waitLeft time.Duration
	// replica says how this data node, a replica, falls short of streaming
	// from the leader; "" when it streams or is not a replica.
	replica string
	// disk is the data volume as a problem (D37), or "".
	disk string
	// lapse is an unresolved lapse (D36) as a problem, or ""; lapseHeld: it
	// keeps the Postgres container, and with it Patroni, stopped.
	lapse     string
	lapseHeld bool
	// diskHold is the hold of a Postgres container killed for a full data
	// volume (D37) as a problem, or "".
	diskHold string
	// diskGaveUp is a handover for a full data volume that the other node
	// took (D37), as a problem until a test write works here again, or "".
	diskGaveUp string
	// tlHold is the hold for a timeline collision (D45), or a stalled
	// rejoin, as a problem, or ""; tlHeld: the hold keeps the Postgres
	// container, and with it Patroni, stopped.
	tlHold string
	tlHeld bool
	// extra problems (Patroni's configuration).
	extra []string
}

// autoProblems lists how the node, or the cluster as this node sees it, falls
// short. Any problem makes status exit non-zero.
func autoProblems(f autoFacts) []string {
	var out []string
	add := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }
	if f.materialErr != nil {
		add("the cluster material is not usable: %v", f.materialErr)
	}
	if f.quorumKnown && !f.quorum.HasQuorum {
		add("the coordination store has no quorum (%d of %d members healthy): no node can hold the leader lock",
			f.quorum.Healthy, f.quorum.Total)
	}
	if !f.witness && f.materialErr == nil {
		leader := f.view.leader
		switch {
		case !f.view.asked:
		case f.view.err != nil && f.lapseHeld:
			add("Patroni does not answer because the Postgres container it runs in is kept stopped: this node's lock lapsed (D36)")
		case f.view.err != nil && f.diskHold != "":
			add("Patroni does not answer because the Postgres container it runs in is kept stopped: its data volume is full (D37)")
		case f.view.err != nil && f.tlHeld:
			add("Patroni does not answer because the Postgres container it runs in is kept stopped: this node is held for a " +
				"timeline collision (D45)")
		case f.view.err != nil:
			add("%s", f.view.why)
		case leader && !f.confirmed:
			add("this node holds the leader lock but its epoch is not confirmed in the store: %s", orDefault(f.epochWhy, "not checked yet"))
		}
		switch {
		case leader && f.waitLeft > 0:
			add("this node holds the leader lock and waits %s more for the previous leader's serving lease to end before it starts Synapse",
				f.waitLeft.Round(time.Second))
		case leader && !f.synRunning:
			add("this node holds the leader lock but Synapse is not running%s", f.synBackoff)
		case leader && !f.synHealthy && f.synProbe != "":
			add("this node holds the leader lock; %s", f.synProbe)
		case leader && !f.synHealthy:
			add("this node holds the leader lock but Synapse is not healthy")
		case leader && !f.announced:
			add("not announced to the traffic backend")
		case !leader && f.synRunning:
			add("Synapse is running on a node that does not hold the leader lock")
		}
	}
	if f.lockKnown && f.lockHolder == "" && (!f.quorumKnown || f.quorum.HasQuorum) {
		add("no member holds the leader lock, so nothing serves the homeserver")
	}
	if f.replica != "" && !f.witness {
		add("%s", f.replica)
	}
	if f.disk != "" && !f.witness {
		add("%s", f.disk)
	}
	if f.lapse != "" && !f.witness {
		add("%s", f.lapse)
	}
	if f.tlHold != "" && !f.witness {
		add("%s", f.tlHold)
	}
	if f.diskHold != "" && !f.witness {
		add("%s", f.diskHold)
	} else if f.diskGaveUp != "" && !f.witness {
		add("%s", f.diskGaveUp)
	}
	return append(out, f.extra...)
}

// autoCachedFacts are the facts as the last tick left them, for the peer API.
func (a *Agent) autoCachedFacts() autoFacts {
	gs := a.gate.Status()
	a.mu.Lock()
	announced := a.announced
	a.mu.Unlock()
	am := a.am
	now := a.queryClock()
	wall := a.now()
	am.mu.Lock()
	defer am.mu.Unlock()
	st := am.sm.Status(now)
	tlHold, tlHeld := tlProblemOf(&am.disk, wall, patroniState(am.view))
	return autoFacts{witness: am.witness, materialErr: am.loadErr, view: am.view,
		confirmed: st.Standing == "active", epochWhy: st.Why, waitLeft: st.WaitLeft,
		synRunning: gs.Running, synHealthy: gs.Running && gs.Healthy, synProbe: probeText(gs, announced), synBackoff: startBackoffNote(gs),
		announced: announced, disk: a.diskProblem(),
		lapseHeld: am.lapse != nil && am.lapse.hold, lapse: lapseText(am.lapse), diskHold: diskHoldText(am.diskHold),
		diskGaveUp: diskGaveUpText(am.disk.DiskGaveUp), tlHold: tlHold, tlHeld: tlHeld}
}

// autoStatus is Status in auto and witness modes.
func (a *Agent) autoStatus(ctx context.Context) StatusReport {
	am := a.am
	witness := am.witness
	pc, ec, lerr := a.autoClients()
	var peer PeerClient
	var pi *PeerInfo
	if !witness {
		peer, pi = a.peerClient()
	}
	// Each member's status and certificate, and the peer's state: asked
	// alongside the reads, and not always waited for to the end (D56).
	probes := a.startStatusProbes(ctx, ec, peer, pi)

	qctx, cancel := context.WithTimeout(ctx, autoStatusTimeout)
	defer cancel()
	var (
		wg          sync.WaitGroup
		rec         leaderRecord
		recFound    bool
		recErr      error
		lockVal     []byte
		lockFound   bool
		lockErr     error
		view        patroniView
		cl          patroni.Cluster
		clErr       error
		snap        pgSnapshot
		synFound    bool
		synRunning  bool
		synWatch    string
		tlKVs       map[string]etcdgw.KV
		tlErr       error
		tlHook      string
		clusterName = a.cfg.Auto.Cluster
	)
	run := func(f func()) {
		wg.Add(1)
		go func() { defer wg.Done(); f() }()
	}
	if ec != nil {
		run(func() { rec, _, recFound, recErr = readLeaderRecord(qctx, ec, leaderKey(clusterName)) })
		run(func() { lockVal, _, lockFound, lockErr = ec.Get(qctx, patroniLeaderKey(clusterName)) })
		if !witness {
			run(func() { tlKVs, _, tlErr = ec.GetKeysAt(qctx, timelineKeys(a.cfg, false)...) })
		}
	}
	if !witness {
		if pc != nil {
			run(func() { view = a.evalPatroni(qctx, pc) })
			run(func() { cl, clErr = pc.Cluster(qctx) })
		}
		run(func() { snap = a.refreshPG(qctx) })
		run(func() { tlHook = a.timelineHookState(qctx) })
		// The engine's word, not only the gate's last look: something
		// else may have started Synapse since the last tick.
		run(func() {
			if ct, err := a.eng.Find(qctx, a.synapseRef); err == nil {
				synFound, synRunning = true, ct.Running
				synWatch = leaseWatcherProblem(ct, a.cfg.Synapse.LeaseDir)
			}
		})
	}
	wg.Wait()
	probes.wait(ctx)
	pr := probes.results()
	eps, certs := pr.eps, pr.certs

	r := StatusReport{Time: a.now().UTC()}
	a.mu.Lock()
	r.Operation = a.op
	announced := a.announced
	syncer, why := a.syncer, a.mayPushLocked()
	info := a.peerInfo
	a.mu.Unlock()

	st := a.lead.Current()
	n := &r.Node
	n.NodeID, n.Role, n.Epoch, n.Version = a.cfg.NodeID, string(st.Role), st.Epoch, version.Version

	as := &AutoStatus{Mode: a.cfg.Mode, Cluster: clusterName}
	r.Auto = as
	if lerr != nil {
		as.MaterialError = lerr.Error()
	}

	f := autoFacts{witness: witness, materialErr: lerr, announced: announced, disk: a.diskProblem(), lapseHeld: a.lapseHolds(),
		lapse: a.lapseMessage(), diskHold: a.diskHoldMessage(), diskGaveUp: a.diskGaveUpMessage()}
	var ownLed *auto.TimelineLed
	var ownHold *auto.TimelineHold
	if !witness {
		ownLed, ownHold = a.tlPublished()
		a.am.mu.Lock()
		d := a.am.disk
		a.am.mu.Unlock()
		f.tlHold, f.tlHeld = tlProblemOf(&d, a.now(), patroniState(view))
		as.Rejoin = rejoinStatus(&d, a.now())
	}
	if ec != nil {
		q := etcdgw.Summarise(eps)
		f.quorumKnown, f.quorum = true, q
		as.Quorum = &QuorumStatus{Total: q.Total, Healthy: q.Healthy, HasQuorum: q.HasQuorum, Tolerates: q.Tolerates}
		as.Etcd = a.etcdMembers(eps)
		for i, waited := range pr.noAnswer {
			as.Etcd[i].NoAnswerWithin = waited
		}
		as.EtcdLeader = a.etcdLeaderStatus(eps, as.Etcd)
		a.quorumWarning(q, as.Etcd)
		switch {
		case recErr != nil:
			as.LeaderRecordError = recErr.Error()
		case recFound:
			as.LeaderRecord = &LeaderRecordStatus{Node: rec.Node, Epoch: rec.Epoch, Released: rec.Released}
			if witness {
				// A witness has no epoch of its own; show the cluster's.
				n.Epoch = rec.Epoch
			}
		}
		switch {
		case lockErr != nil:
			as.LockHolderError = lockErr.Error()
		case lockFound:
			as.LockHolder = strings.TrimSpace(string(lockVal))
			f.lockKnown, f.lockHolder = true, as.LockHolder
		default:
			f.lockKnown = true
		}
	}

	if witness {
		a.warn.clear(wAutoLock)
	} else {
		gs := a.gate.Status()
		if synFound && synRunning != gs.Running {
			gs.Running, gs.Healthy = synRunning, false
			gs.Reason = "changed since the agent last looked"
			// A start the back-off held is not held for a running Synapse.
			gs.NextStart = time.Time{}
		}
		n.Synapse = synapseStatusOf(gs)
		f.synRunning, f.synHealthy = gs.Running, gs.Running && gs.Healthy
		f.synProbe = probeText(gs, announced)
		f.synBackoff = startBackoffNote(gs)
		n.Postgres = postgresStatus(snap)
		n.Postgres.Disk = a.diskReport()
		n.Sync = SyncStatus{Active: why == "" && syncer != nil, Inactive: why}
		if info != nil {
			n.Sync.Target = orDefault(a.cfg.Sync.Target, info.SyncTarget)
		}
		if syncer != nil {
			ss := syncer.Status()
			n.Sync.Running = ss.Running
			n.Sync.LastConfigSuccess, n.Sync.LastMediaSuccess = ss.LastConfigSuccess, ss.LastMediaSuccess
			n.Sync.LastError, n.Sync.LastErrorAt = ss.LastError, ss.LastErrorAt
		}
		n.Traffic = TrafficStatus{Backend: a.traffic.Name(), Announced: announced, Independent: a.traffic.Independent()}
		ei := a.eng.Info()
		n.Engine = EngineStatus{Kind: ei.Kind, Version: ei.Version, Socket: ei.Socket, Rootless: ei.Rootless}

		ss := a.serveStatus()
		confirmed := ss.Standing == "active"
		as.Epoch = &AutoEpochStatus{Confirmed: confirmed, Epoch: st.Epoch, Floor: ss.Floor}
		if !confirmed {
			as.Epoch.Reason = ss.Why
			if view.asked && !view.leader {
				as.Epoch.Reason = "this node does not hold the leader lock"
			}
		}
		f.confirmed, f.epochWhy = confirmed, ss.Why
		as.Lease, f.waitLeft = a.leaseStatus(ss), ss.WaitLeft
		as.StoreReads = a.am.reads.summary(time.Now(), a.storeBudget(), a.stopAfter())
		as.Fence = a.fenceStatus(view)
		as.PatroniConfig, f.extra = a.patroniConfigStatus()
		if pc != nil {
			f.view = view
			as.Patroni = patroniStatus(a.cfg.PatroniURL(), view, cl, clErr)
			if clErr == nil && !f.lockKnown {
				f.lockKnown, f.lockHolder = true, cl.Leader
			}
			as.PromotionWithheld = a.promotionWithheld(cl, clErr, f)
			if kv, ok := tlKVs[auto.TimelineKey(clusterName)]; ok && tlErr == nil && as.PromotionWithheld != "" {
				// The reason when it is the reservation (D49).
				if why := a.promotionWithheldNewer(cl, kv, a.promoteAccepted()); why != "" {
					as.PromotionWithheld = why
				}
			}
			f.replica = replicaNotStreaming(a.cfg.NodeID, view, cl, clErr, snap, a.startingFor())
			if ec != nil {
				tf := timelineFacts(a.cfg, tlKVs, tlErr, cl, clErr, tlHook, true)
				ownTimelineFacts(&tf, a.cfg.NodeID, ownLed, ownHold, view.leader, snap)
				as.Timeline = timelineStatus(tf)
				as.Timeline.Led, as.Timeline.Hold = ownLed, ownHold
				as.Timeline.PromoteAccepted = a.promoteAccepted()
				as.Timeline.Standoff = a.standoffStatus()
				if as.Timeline.Level == auto.TimelineWarn {
					a.warn.set(wAutoTimeline, as.Timeline.Message)
				} else {
					a.warn.clear(wAutoTimeline)
				}
			}
			if w := replicaLagWarning(a.cfg.NodeID, a.cfg.Auto.Patroni.MaximumLagOnFailover, view, cl, clErr); w != "" {
				a.warn.set(wAutoReplica, w)
			} else {
				a.warn.clear(wAutoReplica)
			}
		}
		if as.PromotionWithheld != "" {
			a.warn.set(wAutoLock, as.PromotionWithheld)
		} else {
			a.warn.clear(wAutoLock)
		}
		r.Peer = pr.peer
	}
	r.Problems = autoProblems(f)
	if p := timelineProblem(as.Timeline); p != "" {
		r.Problems = append(r.Problems, p)
	}
	if why := a.storeLostWhy(); why != "" {
		as.StoreLost = why
		r.Problems = append([]string{storeLostMessage(why)}, r.Problems...)
	}
	if ec != nil {
		if p := etcdLeaderCertProblem(eps, as.Etcd, certs, a.now()); p != "" {
			r.Problems = append(r.Problems, p)
		}
	}
	if ls := a.lapseStatus(); ls != nil && !witness {
		as.Lapse = ls
	}
	if !witness {
		a.am.mu.Lock()
		as.EtcdClusterID = a.am.disk.EtcdCluster
		a.am.mu.Unlock()
	}
	if !witness && snap.err != nil {
		r.Problems = append(r.Problems, "cannot read Postgres status: "+snap.err.Error())
	}
	r.Warnings = a.warn.list()
	if !witness && synRunning && synWatch != "" {
		// A container from an older compose file: nothing stops this
		// Synapse when its lease ends while the engine does not answer.
		r.Warnings = append(r.Warnings, Warning{Key: wLeaseWatcher, Since: r.Time,
			Message: "Synapse runs here without synha's lease watcher (" + synWatch + "): when its serving lease ends while " +
				"the container engine does not answer, nothing stops it (D39). Switch over, then recreate the container from " +
				"this release's compose file (`compose up --no-start --force-recreate synapse`)"})
	}
	r.Healthy = len(r.Problems) == 0
	return r
}

// replicaStartStuck is how long Patroni may report a replica's Postgres
// starting before status reports the replica as unable to take over. A
// replica that needs WAL the leader no longer has before it can accept
// connections stays starting for good (after a double promotion and
// pg_rewind, found by the degraded suite's SlowLink). An ordinary start ends
// far sooner: in the end-to-end suites, 707 starts of Postgres (crash
// recoveries and rewinds included) accepted connections within 3 s. On a
// real database, crash recovery replays at most the WAL since the last
// checkpoint, and a rewound replica the WAL the leader wrote since the two
// diverged; both take seconds, or a minute for a large backlog.
const replicaStartStuck = 2 * time.Minute

// nextStartingSince is the start of the run of loop answers in which Patroni
// reports this node's Postgres starting: the first such answer's time, kept
// while the answers say starting, and zero after any other answer or none.
func nextStartingSince(prev time.Time, v patroniView, self string) time.Time {
	if !v.asked || v.err != nil || v.status.Name != self || v.status.State != "starting" {
		return time.Time{}
	}
	if prev.IsZero() {
		return v.at
	}
	return prev
}

// startingFor is how long the loop's answers from Patroni have reported this
// node's Postgres starting, 0 when the last one did not.
func (a *Agent) startingFor() time.Duration {
	a.am.mu.Lock()
	since := a.am.startingSince
	a.am.mu.Unlock()
	if since.IsZero() {
		return 0
	}
	return a.now().Sub(since)
}

// replicaNotStreaming says when this data node is a replica of the leader in
// Patroni's view whose Postgres runs in recovery without streaming from it,
// or has been starting for replicaStartStuck (startingFor, from the loop's
// answers; v, this status's own answer, must still say starting). Such a
// replica cannot take over, and when the WAL it needs was removed from the
// leader it never catches up by itself, while everything else looks healthy.
// "" otherwise.
func replicaNotStreaming(self string, v patroniView, cl patroni.Cluster, clErr error, snap pgSnapshot, startingFor time.Duration) string {
	if !v.asked || v.err != nil || v.leader || !isReplicaRole(v.status.Role) ||
		clErr != nil || cl.Leader == "" || cl.Leader == self {
		return ""
	}
	if v.status.State == "starting" {
		// Postgres does not answer before it reaches a consistent state, so
		// the agent does not ask it (holdPostgres): only the time tells.
		if startingFor < replicaStartStuck {
			return ""
		}
		return fmt.Sprintf("this node is a replica of %s, but Patroni has reported its Postgres starting for %s: it does not "+
			"accept connections and does not stream, so it cannot take over. It may still be replaying WAL. If its Postgres log "+
			"(`compose logs postgres`) says that a requested WAL segment has already been removed (as after a double promotion "+
			"and pg_rewind), it never catches up by itself: run `synha rejoin` here (runbook \"A replica cannot catch up\"). "+
			"If it repeats `unexpected timeline ID`, a timeline placeholder may sit on top of its history: a restart of "+
			"Postgres removes it (runbook \"Look for a timeline placeholder\")",
			cl.Leader, startingFor.Round(time.Second))
	}
	s := snap.status
	if snap.err != nil || !s.Running || !s.InRecovery || s.Streaming {
		return ""
	}
	if h, ok := s.WalReceiverHang(10 * time.Second); ok {
		// The walreceiver waits on a connection that does not answer.
		return fmt.Sprintf("this node is a replica of %s but does not stream from it: its walreceiver %s. The network, or "+
			"the leader's Postgres, does not answer its connection, and nothing in Postgres ends that wait: the agent stops a "+
			"walreceiver hung for %s (D45), or the kernel ends its connection when what it sent has gone unacknowledged for 2 "+
			"minutes (the Patroni image's libpq keepalives, D52), and Postgres starts a new one. It cannot take over, and what the "+
			"leader writes now is not here (runbook \"A replica cannot catch up\")", cl.Leader, h.Describe(), walrcvStuckAfter)
	}
	if note := s.StreamingNote(); note != "" {
		// Patroni's "streaming" is the walreceiver's flag: no answer here.
		return fmt.Sprintf("this node is a replica of %s but does not stream from it: %s. It cannot take over, and what "+
			"the leader writes now is not here", cl.Leader, note)
	}
	state, lag := "not in Patroni's view", "lag unknown"
	if m, ok := findMember(cl, self); ok {
		if m.State == "streaming" {
			return ""
		}
		state = "Patroni state " + orDefault(m.State, "unknown")
		if m.LagBytes >= 0 {
			lag = fmt.Sprintf("%d bytes behind", m.LagBytes)
		}
	}
	return fmt.Sprintf("this node is a replica of %s but does not stream from it (%s, %s), so it cannot take over. "+
		"If its Postgres log (`compose logs postgres`) says that a requested WAL segment has already been removed, it "+
		"never catches up by itself: run `synha rejoin` here (runbook \"A replica cannot catch up\")", cl.Leader, state, lag)
}

// replicaLagWarning is the leader's warning about a replica that is further
// behind than auto.patroni.maximum_lag_on_failover: Patroni would not promote
// it, so the cluster has no node to fail over to.
func replicaLagWarning(self string, maxLag int64, v patroniView, cl patroni.Cluster, clErr error) string {
	if !v.leader || clErr != nil {
		return ""
	}
	var parts []string
	for _, m := range cl.Members {
		if m.Name == self || !isReplicaRole(m.Role) || m.LagBytes < 0 || m.LagBytes <= maxLag {
			continue
		}
		parts = append(parts, fmt.Sprintf("%s is %d bytes behind (state %s)", m.Name, m.LagBytes, orDefault(m.State, "unknown")))
	}
	if len(parts) == 0 {
		return ""
	}
	return fmt.Sprintf("%s, more than auto.patroni.maximum_lag_on_failover (%d bytes): Patroni would not promote it, so losing "+
		"this node stops the homeserver. If it does not catch up, run `synha rejoin` on it (runbook \"A replica cannot catch up\")",
		strings.Join(parts, "; "), maxLag)
}

// leaseStatus is the serving lease's part of status, from the machine.
func (a *Agent) leaseStatus(st serve.Status) *LeaseStatus {
	ls := &LeaseStatus{Epoch: st.Epoch, Length: a.cfg.Auto.ServeLease.String(), Valid: st.Serving}
	if st.Standing == "given up" || st.Standing == "released" {
		ls.Revoked = st.Why
	}
	if st.Epoch == 0 {
		return ls
	}
	ls.ConfirmedAgo = st.ConfirmedAgo.Round(100 * time.Millisecond).String()
	if st.Serving {
		ls.StopIn = st.StopIn.Round(100 * time.Millisecond).String()
	}
	if st.WaitLeft > 0 {
		ls.WaitLeft = st.WaitLeft.Round(100 * time.Millisecond).String()
	}
	return ls
}

// autoPeerStatus asks the peer agent for its state, as manual status does.
func (a *Agent) autoPeerStatus(ctx context.Context, peer PeerClient, pi *PeerInfo) *PeerStatus {
	ps := &PeerStatus{NodeID: pi.NodeID, Address: pi.APIAddress}
	pctx, cancel := context.WithTimeout(ctx, autoStatusTimeout)
	defer cancel()
	pst, err := peer.State(pctx)
	if err == nil {
		ps.Reachable, ps.State = true, &pst
	} else {
		ps.Error = err.Error()
	}
	if lc := peer.LastContact(); !lc.IsZero() {
		ps.LastContact = lc.UTC()
	}
	return ps
}

// etcdMembers names the node behind each endpoint.
func (a *Agent) etcdMembers(eps []etcdgw.EndpointStatus) []EtcdMemberStatus {
	out := make([]EtcdMemberStatus, 0, len(eps))
	for _, e := range eps {
		m := EtcdMemberStatus{Endpoint: e.Endpoint, Reachable: e.Reachable, Error: e.Err, Leader: e.IsLeader, Version: e.Version}
		if u, err := url.Parse(e.Endpoint); err == nil {
			host := u.Hostname()
			for _, mem := range a.cfg.Auto.Members {
				if ip := net.ParseIP(mem.Address); mem.Address == host || (ip != nil && ip.Equal(net.ParseIP(host))) {
					m.Member = mem.NodeID
				}
			}
		}
		out = append(out, m)
	}
	return out
}

// certProber is the store client's certificate probe
// (etcdgw.Client.ServerCerts).
type certProber interface {
	ServerCerts(ctx context.Context) []etcdgw.ServerCert
}

// etcdLeaderCertProblem is a problem when the member that leads etcd
// presents a server certificate that has expired (D43), "" otherwise. The
// leader is the one the members at the highest term agree on; one that does
// not answer this node (an expired certificate refuses this node's
// connections) is told by elimination, as the only member that did not
// answer. members names the endpoints (etcdMembers, in eps's order).
func etcdLeaderCertProblem(eps []etcdgw.EndpointStatus, members []EtcdMemberStatus, certs []etcdgw.ServerCert, now time.Time) string {
	var term uint64
	for _, e := range eps {
		if e.Reachable && e.RaftTerm > term {
			term = e.RaftTerm
		}
	}
	leaderID := ""
	for _, e := range eps {
		if !e.Reachable || e.RaftTerm != term || e.LeaderID == "" || e.LeaderID == "0" {
			continue
		}
		if leaderID != "" && leaderID != e.LeaderID {
			return "" // no agreement on who leads
		}
		leaderID = e.LeaderID
	}
	if leaderID == "" {
		return ""
	}
	at := -1
	var silent []int
	for i, e := range eps {
		switch {
		case e.Reachable && e.MemberID == leaderID:
			at = i
		case !e.Reachable:
			silent = append(silent, i)
		}
	}
	if at < 0 && len(silent) == 1 {
		at = silent[0]
	}
	if at < 0 {
		return ""
	}
	ep := strings.TrimRight(eps[at].Endpoint, "/")
	var notAfter time.Time
	for _, c := range certs {
		if strings.TrimRight(c.Endpoint, "/") == ep && c.Expired(now) {
			notAfter = c.NotAfter
		}
	}
	if notAfter.IsZero() {
		return ""
	}
	who := ep
	if at < len(members) && members[at].Member != "" {
		who = members[at].Member
	}
	return fmt.Sprintf("etcd's leader is %[1]s's member, whose certificate expired at %[2]s: no client and no other member can "+
		"open a new connection to it, so the lease renewals the other members pass to it fail (Patroni's leader lock may lapse), "+
		"and a member whose link to it breaks stays cut off. Renew %[1]s's certificate (`synha auto renew`; see Renew "+
		"certificates in the README; etcd takes the new file without a restart), or, if that cannot be done now, stop %[1]s's "+
		"etcd (`compose stop etcd` on %[1]s) so that the other two members elect a leader, and start it again once it is renewed. "+
		"The serving node's agent moves leadership off it by itself when it can (D43)", who, notAfter.UTC().Format(time.RFC3339))
}

// quorumWarning warns when the store survives no further failure.
func (a *Agent) quorumWarning(q etcdgw.Quorum, members []EtcdMemberStatus) {
	if !q.HasQuorum || q.Tolerates > 0 {
		a.warn.clear(wAutoQuorum)
		return
	}
	var down []string
	for _, m := range members {
		if !m.Reachable {
			down = append(down, orDefault(m.Member, m.Endpoint))
		}
	}
	sort.Strings(down)
	msg := fmt.Sprintf("the coordination store tolerates no further failure: %d of %d members are healthy", q.Healthy, q.Total)
	if len(down) > 0 {
		msg += " (unreachable: " + strings.Join(down, ", ") + ")"
	}
	a.warn.set(wAutoQuorum, msg+"; losing one more member stops the homeserver")
}

// patroniStatus renders Patroni's answers.
func patroniStatus(u string, v patroniView, cl patroni.Cluster, clErr error) *PatroniStatus {
	ps := &PatroniStatus{URL: u, Reachable: v.asked && v.err == nil}
	if v.err != nil {
		ps.Error = v.err.Error()
	}
	s := v.status
	ps.Name, ps.Role, ps.State, ps.Timeline = s.Name, s.Role, s.State, s.Timeline
	ps.HoldsLock, ps.LockHoldingPrimary = v.holdsLock, v.leader
	ps.Paused, ps.PendingRestart = s.Paused || cl.Paused, s.PendingRestart
	if clErr != nil {
		ps.ClusterError = clErr.Error()
		return ps
	}
	ps.Leader = cl.Leader
	for _, m := range cl.Members {
		ps.Members = append(ps.Members, PatroniMemberStatus{Name: m.Name, Role: m.Role, State: m.State, Timeline: m.Timeline, LagBytes: m.LagBytes})
	}
	return ps
}

// promotionWithheld explains a cluster with replicas and no leader.
func (a *Agent) promotionWithheld(cl patroni.Cluster, clErr error, f autoFacts) string {
	if clErr != nil || cl.Leader != "" || (f.lockKnown && f.lockHolder != "") || (f.quorumKnown && !f.quorum.HasQuorum) {
		return ""
	}
	var reps []string
	for _, m := range cl.Members {
		if !isReplicaRole(m.Role) {
			continue
		}
		lag := "lag unknown"
		if m.LagBytes >= 0 {
			lag = fmt.Sprintf("%d bytes behind", m.LagBytes)
		}
		reps = append(reps, fmt.Sprintf("%s (%s, %s)", m.Name, orDefault(m.State, "state unknown"), lag))
	}
	if len(reps) == 0 {
		return ""
	}
	are := "is a replica"
	if len(reps) > 1 {
		are = "are replicas"
	}
	return fmt.Sprintf("no member holds the leader lock although %s %s: Patroni is withholding automatic promotion, "+
		"for example because the replica is more than auto.patroni.maximum_lag_on_failover (%d bytes) behind. "+
		"Check the lag (accepting it loses those writes), then run `synha promote` on the replica to make it leader",
		strings.Join(reps, " and "), are, a.cfg.Auto.Patroni.MaximumLagOnFailover)
}
