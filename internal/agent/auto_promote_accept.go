package agent

// No promotion below another node's newer timeline (design D49).
//
// A node whose timeline is behind the last leader's may not have the writes
// that leader accepted; promoting it discards them. Patroni's check_timeline
// (rendered in bootstrap.dcs and written back by the leader, auto_pconfig.go)
// keeps such a replica out of the leader race when Patroni's /history shows
// the newer timeline; the pre_promote hook (synha_timeline.py) refuses the
// promotion when the timeline reservation, made by another node's hook or
// raised by an agent, is above the timeline the node's Postgres replays on,
// which also covers the timelines /history does not show (a placeholder gap
// makes Patroni's cluster timeline the abandoned number).
//
// `synha promote --yes` overrides it: after the operator confirms, the agent
// publishes an acceptance of the current reservation (auto.PromoteAcceptance:
// its timeline, node and the key's mod revision) in this node's record before
// it asks Patroni for the failover. The hook takes it only for that one
// reservation, before it expires; the promotion it lets through reserves a
// new number, so it applies once. The tick removes it from the state file
// and the record once the reservation changed or it expired.

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// promoteAcceptWindow is how long an acceptance stands: longer than Patroni
// needs to act on the failover after a refusal (its backoff of ttl after a
// released lock, plus a loop).
var promoteAcceptWindow = 10 * time.Minute

// promoteAccepted is the acceptance this node publishes, nil when none.
func (a *Agent) promoteAccepted() *auto.PromoteAcceptance {
	if a.am == nil {
		return nil
	}
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	if a.am.disk.PromoteAccepted == nil {
		return nil
	}
	acc := *a.am.disk.PromoteAccepted
	return &acc
}

// promoteAcceptanceOf is the acceptance of the reservation sv shows, for a
// promotion of this node; nil when the reservation is this node's own or
// there is none.
func (a *Agent) promoteAcceptanceOf(sv storeView) *auto.PromoteAcceptance {
	if !sv.ok() {
		return nil
	}
	return auto.PromoteAcceptanceFor(sv.counterVal, sv.counterFound, sv.counterRev, a.cfg.NodeID, a.now(), promoteAcceptWindow)
}

// publishPromoteAcceptance writes acc to the state file and this node's
// record, before Patroni is asked: the hook reads it from the record. On a
// failed write the state is as before.
func (a *Agent) publishPromoteAcceptance(ctx context.Context, acc *auto.PromoteAcceptance) error {
	var before *auto.PromoteAcceptance
	a.autoNote(func(s *autoStateDisk) { before, s.PromoteAccepted = s.PromoteAccepted, acc })
	if err := a.publishNodeRecord(ctx); err != nil {
		a.autoNote(func(s *autoStateDisk) { s.PromoteAccepted = before })
		return err
	}
	a.log.Error("THE OPERATOR ACCEPTS A PROMOTION OVER ANOTHER NODE'S TIMELINE RESERVATION (`synha promote --yes`, D49): "+
		"writes that node accepted on that timeline, and this node never received, are lost", "timeline", acc.Timeline,
		"reserved_by", orDefault(acc.Node, "an agent's raise"), "counter_revision", acc.CounterRevision,
		"until", time.Unix(acc.Until, 0).UTC().Format(time.RFC3339))
	return nil
}

// promoteAcceptTick ends the acceptance once the reservation it names
// changed (the promotion it let through reserved a new number, or another
// did) or it expired, from the tick's read of the store.
func (a *Agent) promoteAcceptTick(ctx context.Context, sv storeView) {
	acc := a.promoteAccepted()
	if acc == nil {
		return
	}
	now := a.now()
	expired := now.Unix() >= acc.Until
	if !expired && (!sv.ok() || acc.Matches(sv.counterVal, sv.counterFound, sv.counterRev, now)) {
		return
	}
	a.autoNote(func(s *autoStateDisk) { s.PromoteAccepted = nil })
	why := "the timeline reservation changed"
	if expired {
		why = "it expired"
	}
	a.log.Info("the acceptance of a promotion over another node's timeline reservation ends (D49): "+why, "timeline", acc.Timeline,
		"reserved_by", orDefault(acc.Node, "an agent's raise"))
	a.housekeepSoon.Store(true)
	if err := a.publishNodeRecord(ctx); err != nil {
		a.log.Debug("could not publish the node record now; the housekeeping loop does", "error", err)
	}
}

// newerReservationPrompt is the part of `synha promote`'s prompt about a
// reservation of another node's above this node's timeline mine (Patroni's
// member timeline, 0 when unknown), "" when it is not above.
func newerReservationPrompt(acc *auto.PromoteAcceptance, mine int64) string {
	if acc == nil || (mine > 0 && acc.Timeline <= mine) {
		return ""
	}
	who := acc.Node
	if who == "" {
		who = "the node that led on it"
	}
	tl := "this node's timeline (Patroni does not report it)"
	if mine > 0 {
		tl = fmt.Sprintf("this node's timeline %d", mine)
	}
	return fmt.Sprintf(" The timeline reservation is %d, above %s: %s may have accepted writes on timeline %d that "+
		"this node never received, and they are lost too (D49).", acc.Timeline, tl, who, acc.Timeline)
}

// promotionWithheldNewer explains a leaderless cluster whose replicas are
// behind the timeline reservation (D49): Patroni's check_timeline and the
// pre_promote hook keep them from the lock. counter is the reservation's key
// as read; acc this node's acceptance.
func (a *Agent) promotionWithheldNewer(cl patroni.Cluster, counter etcdgw.KV, acc *auto.PromoteAcceptance) string {
	rec, err := auto.ParseTimelineRecord(counter.Value)
	if err != nil {
		return ""
	}
	var behind []string
	reserverRuns := false
	for _, m := range cl.Members {
		if isReplicaRole(m.Role) && m.Name == rec.Node && m.Timeline >= rec.Timeline {
			reserverRuns = true
		}
		if !isReplicaRole(m.Role) || m.Name == rec.Node || (m.Timeline > 0 && m.Timeline >= rec.Timeline) {
			continue
		}
		tl := "an unknown timeline"
		if m.Timeline > 0 {
			tl = fmt.Sprintf("timeline %d", m.Timeline)
		}
		behind = append(behind, fmt.Sprintf("%s (on %s)", m.Name, tl))
	}
	if len(behind) == 0 {
		return ""
	}
	who := rec.Node
	if who == "" {
		who = "the node that led on it"
	}
	msg := fmt.Sprintf("no member holds the leader lock, and the timeline reservation %d (%s) is above the timeline of %s: "+
		"Patroni does not promote a replica behind it (check_timeline and the pre_promote hook, D49), since %s may have accepted "+
		"writes on timeline %d that the replica never received. ", rec.Timeline, auto.DescribeReservation(rec),
		strings.Join(behind, " and "), who, rec.Timeline)
	if reserverRuns {
		// Patroni defers to a member whose WAL position is ahead, whatever
		// its timeline: the refused replica can keep the reserver out. The
		// reserver's agent ends that (D53).
		_, wait := a.standoffTimings()
		msg += fmt.Sprintf("%s runs on that timeline but does not take the lock, for example because Patroni defers to a "+
			"replica whose WAL position is ahead on an older timeline. The agent on %s asks Patroni for a failover to it once "+
			"no member has held the lock for %s (D53); `synha status` on %s says when, or why not. To do it now, run "+
			"`synha promote --yes` on %s, which has the newest timeline; that loses nothing acknowledged since the failover to it. "+
			"Patroni then rewinds the other "+
			"replica and makes it follow (if it cannot, run `synha rejoin` on it once %s leads)", who, who, wait, who, who, who)
	} else {
		msg += fmt.Sprintf("Start %s again: it leads, and Patroni makes the replica follow it (if the replica cannot, run "+
			"`synha rejoin` on it once %s leads; with no leader there is nothing to copy from). If %s is lost, run "+
			"`synha promote --yes` on the replica to make it leader; that loses those writes", who, who, who)
	}
	if acc.Matches(counter.Value, true, counter.ModRevision, a.now()) {
		msg += fmt.Sprintf(". `synha promote --yes` on this node accepted that until %s: Patroni promotes this node "+
			"when it acts on the failover", time.Unix(acc.Until, 0).UTC().Format(time.RFC3339))
	}
	return msg
}
