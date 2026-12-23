package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
)

// --- handover (D6) -------------------------------------------------------------

func isReplicaRole(role string) bool {
	switch role {
	case "replica", "sync_standby", "quorum_standby":
		return true
	}
	return false
}

func findMember(cl patroni.Cluster, name string) (patroni.Member, bool) {
	for _, m := range cl.Members {
		if m.Name == name {
			return m, true
		}
	}
	return patroni.Member{}, false
}

// handoverBlocker says why leadership cannot be handed to member, or "".
func handoverBlocker(cl patroni.Cluster, err error, member string, maxLag int64) string {
	if err != nil {
		return "Patroni's view of the cluster is not available: " + err.Error()
	}
	if cl.Paused {
		return "the cluster is paused (Patroni maintenance mode)"
	}
	m, ok := findMember(cl, member)
	switch {
	case !ok:
		return "Patroni does not list it as a member"
	case !isReplicaRole(m.Role):
		return fmt.Sprintf("its Patroni role is %s, not replica", orDefault(m.Role, "unknown"))
	case m.State != "streaming":
		return fmt.Sprintf("it is %s, not streaming", orDefault(m.State, "in an unknown state"))
	case m.LagBytes < 0:
		return "its replication lag is unknown"
	case m.LagBytes > maxLag:
		return fmt.Sprintf("it is %d bytes behind, more than auto.patroni.maximum_lag_on_failover (%d)", m.LagBytes, maxLag)
	}
	return ""
}

// autoHandover asks Patroni to move leadership to the other data node when
// Synapse stays unhealthy here after the configured number of restarts and
// that node is a streaming replica within the lag limit. It asks at most once
// per autoHandoverBackoff.
func (a *Agent) autoHandover(ctx context.Context, pc PatroniClient, gst synapse.Status) {
	limit := a.cfg.Auto.Patroni.HandoverAfterRestarts
	am := a.am
	am.mu.Lock()
	if gst.Running && gst.Healthy {
		am.handover.restartBase = gst.Restarts
	}
	failed := gst.Restarts - am.handover.restartBase
	last := am.handover.lastAttempt
	am.mu.Unlock()
	failing := failed >= limit && ((gst.Running && !gst.Healthy && gst.ConsecutiveFailures > 0) || (!gst.Running && gst.LastError != ""))
	if limit <= 0 || !failing {
		a.warn.clear(wAutoHandover)
		return
	}
	other, ok := a.cfg.OtherData()
	if !ok {
		a.warn.set(wAutoHandover, fmt.Sprintf("Synapse stays unhealthy after %d restarts, and auto.members lists no other data node to hand over to", failed))
		return
	}
	if !last.IsZero() && a.now().Sub(last) < autoHandoverBackoff {
		a.warn.set(wAutoHandover, fmt.Sprintf("Synapse stays unhealthy after %d restarts; a handover to %s was requested at %s "+
			"and is not requested again before %s", failed, other.NodeID, last.UTC().Format(time.RFC3339),
			last.Add(autoHandoverBackoff).UTC().Format(time.RFC3339)))
		return
	}
	cl, err := a.autoRefreshCluster(ctx, pc, true)
	if why := handoverBlocker(cl, err, other.NodeID, a.cfg.Auto.Patroni.MaximumLagOnFailover); why != "" {
		msg := fmt.Sprintf("Synapse stays unhealthy after %d restarts, but leadership is not handed to %s: %s; "+
			"Synapse keeps being restarted here", failed, other.NodeID, why)
		a.log.Warn("not handing over", "to", other.NodeID, "reason", why)
		a.warn.set(wAutoHandover, msg)
		return
	}

	am.mu.Lock()
	am.handover.lastAttempt = a.now()
	am.mu.Unlock()
	a.log.Warn("handing leadership to the other data node: Synapse stays unhealthy here",
		"to", other.NodeID, "restarts", failed, "last_error", gst.LastError)
	res := a.handOver(ctx, pc, other.NodeID, fmt.Sprintf("Synapse stays unhealthy after %d restarts; handing leadership to %s", failed, other.NodeID))
	switch {
	case res.err == nil:
		a.warn.set(wAutoHandover, fmt.Sprintf("Synapse stayed unhealthy after %d restarts, so a handover to %s was requested at %s", failed, other.NodeID, res.at))
	case res.refused:
		a.warn.set(wAutoHandover, fmt.Sprintf("Synapse stays unhealthy after %d restarts; Patroni refused the handover to %s at %s (%v), "+
			"so Synapse is restarted here", failed, other.NodeID, res.at, res.err))
	default:
		// The request may have reached Patroni: the hold keeps Synapse down
		// for a while.
		a.warn.set(wAutoHandover, fmt.Sprintf("Synapse stayed unhealthy after %d restarts, so a handover to %s was requested at %s; "+
			"Patroni's answer was lost (%v)", failed, other.NodeID, res.at, res.err))
	}
}

// handOverResult is how a handover request went.
type handOverResult struct {
	at      string
	err     error
	refused bool
}

// handOver is the planned handover (D6): it gives the record up, with no
// claim while Patroni moves the lock, stops Synapse (the machine releases
// the record once Synapse is confirmed stopped, rule 4, so the other node
// needs no wait, C7), and asks Patroni to switch over to other. When Patroni
// refuses, this node serves again; when the answer is lost, the hold keeps
// Synapse down for autoHandoverWait.
func (a *Agent) handOver(ctx context.Context, pc PatroniClient, other, why string) handOverResult {
	a.am.handingOver.Store(true)
	defer a.am.handingOver.Store(false)
	a.serveStep(ctx, serve.GiveUp{Why: why, HoldUntil: a.serveClock().Mono + autoHandoverWait})
	a.cancelSync()
	if gst, err := a.autoStopAndWithdraw(ctx, why); err != nil {
		a.synapseWarnings(gst, err)
		a.log.Warn("could not stop Synapse before the handover", "error", err)
	}
	if st := a.serveStatus(); st.Standing != "released" {
		a.log.Warn("the leader record is not marked released before the handover; the other node waits a serving lease",
			"standing", st.Standing)
	}
	// A move of etcd's leadership in flight ends first (D43).
	a.waitPlacement()
	sctx, cancel := context.WithTimeout(ctx, a.switchoverTimeout())
	err := pc.Switchover(sctx, a.cfg.NodeID, other)
	cancel()
	res := handOverResult{at: a.now().UTC().Format(time.RFC3339), err: err}
	var refused *patroni.APIError
	if err != nil && errors.As(err, &refused) && switchoverRefused(refused) {
		res.refused = true
		a.autoResume(ctx, "Patroni refused the handover; Synapse is restarted here")
	}
	return res
}

// switchoverRefused tells a refusal (nothing happens) from Patroni's "status
// unknown" (the switchover may still happen).
func switchoverRefused(e *patroni.APIError) bool {
	return !strings.Contains(strings.ToLower(e.Message), "status unknown")
}

// switchoverTimeout bounds a switchover request: Patroni waits up to
// 2 x max(10 s, loop_wait) for the result before it answers.
func (a *Agent) switchoverTimeout() time.Duration {
	return 2*max(10*time.Second, a.cfg.Auto.Patroni.LoopWait) + 15*time.Second
}

// --- file sync ---------------------------------------------------------------

// replicaBlocker says why member is not known to be a replica, or "".
func replicaBlocker(cl patroni.Cluster, err error, at time.Time, member string) string {
	if at.IsZero() {
		return "Patroni's view of the cluster has not been read yet"
	}
	if err != nil {
		return "Patroni's view of the cluster is not available: " + err.Error()
	}
	m, ok := findMember(cl, member)
	switch {
	case !ok:
		return "Patroni does not list it as a member"
	case !isReplicaRole(m.Role):
		return "its Patroni role is " + orDefault(m.Role, "unknown")
	}
	return ""
}

// autoMayPushLocked is mayPushLocked in auto mode: this node is the
// lock-holding primary with a confirmed epoch, and Patroni lists the peer as
// a replica, so the files of a former leader that still serves are never
// overwritten. Agent.mu is held.
func (a *Agent) autoMayPushLocked() string {
	am := a.am
	if am.witness {
		return "this node is the witness"
	}
	now := a.queryClock()
	am.mu.Lock()
	role, st := am.role, am.sm.Status(now)
	cl, cerr, cat := am.cluster, am.clusterErr, am.clusterAt
	am.mu.Unlock()
	switch {
	case role != autoRoleLeader:
		return "node is not the lock-holding primary"
	case st.Holding:
		return "a handover to the other data node is in progress"
	case !st.Serving:
		return "this node does not serve: " + st.Why
	case a.syncPaused:
		return "paused by an operation"
	case a.peerInfo == nil:
		return "no peer is registered: the other data node has not enrolled"
	case a.syncer == nil:
		if a.syncErr != nil {
			return "not configured: " + a.syncErr.Error()
		}
		return "not configured"
	}
	if why := replicaBlocker(cl, cerr, cat, a.peerInfo.NodeID); why != "" {
		return fmt.Sprintf("peer %s is not known to be a replica: %s", a.peerInfo.NodeID, why)
	}
	return ""
}

// autoReloadPeer reads the peer registry and the cluster token again while
// either is missing: enrolment writes them while the agent runs.
func (a *Agent) autoReloadPeer() {
	a.mu.Lock()
	have, tok := a.peerInfo != nil, a.token
	var cur *PeerInfo
	if have {
		cp := *a.peerInfo
		cur = &cp
	}
	a.mu.Unlock()
	if !have || tok == "" {
		am := a.am
		am.mu.Lock()
		due := am.peerAt.IsZero() || a.now().Sub(am.peerAt) >= autoPeerEvery
		if due {
			am.peerAt = a.now()
		}
		am.mu.Unlock()
		if due {
			newTok := tok
			if tok == "" {
				if t, err := readSecret(a.cfg.ClusterTokenFile); err == nil {
					newTok = t
				}
			}
			info := cur
			if !have {
				if p, err := a.registry.Load(); err == nil && p != nil {
					info = p
				}
			}
			if newTok != tok || (info != nil && !have) {
				a.log.Info("peer registry or cluster token picked up", "peer", info != nil, "token", newTok != "")
				a.setCluster(newTok, info)
			}
		}
	}
	a.mu.Lock()
	have = a.peerInfo != nil
	a.mu.Unlock()
	if have {
		a.warn.clear(wAutoPeer)
	} else {
		a.warn.set(wAutoPeer, fmt.Sprintf("no peer is registered in %s, so file sync is inactive; "+
			"it starts once the other data node has enrolled (`synha auto join`)", a.registry.Path()))
	}
}
