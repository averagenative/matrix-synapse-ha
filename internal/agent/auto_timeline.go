package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// Unique timeline numbers (design D45): the agent's part. Patroni's
// pre_promote hook in the Patroni image reserves each promotion's number under
// auto.TimelineKey; the agent raises the key to the highest timeline its node
// knows (housekeeping), publishes whether its Patroni runs the hook (the node
// record), and status compares the key with the leader's timeline.

// TimelineStatus is status's view of timeline numbers.
type TimelineStatus struct {
	// Reserved is the highest reserved number, 0 when none is or it is not
	// readable; ReservedBy the node whose promotion reserved it, or "" when
	// an agent raised it.
	Reserved   int64  `json:"reserved,omitempty"`
	ReservedBy string `json:"reserved_by,omitempty"`
	// LeaderTimeline is Patroni's leader's timeline, 0 when not known.
	LeaderTimeline int64 `json:"leader_timeline,omitempty"`
	// Hooks maps each data node to whether its Patroni reserves numbers
	// (auto.TimelineHookState), "" when not known.
	Hooks   map[string]string `json:"hooks,omitempty"`
	Level   string            `json:"level"`
	Message string            `json:"message"`
	// Led and Hold are this node's (auto_tlhold.go).
	Led  *auto.TimelineLed  `json:"led,omitempty"`
	Hold *auto.TimelineHold `json:"hold,omitempty"`
	// PromoteAccepted is this node's standing acceptance of a promotion
	// over another node's newer reservation (D49, auto_promote_accept.go).
	PromoteAccepted *auto.PromoteAcceptance `json:"promote_accepted,omitempty"`
	// Standoff is this node's watch for the WAL position standoff (D53,
	// auto_standoff.go), nil when there is nothing to show.
	Standoff *StandoffStatus `json:"standoff,omitempty"`
}

// timelineKnower is the part of postgres.Manager the counter's raise needs.
type timelineKnower interface {
	KnownTimeline(ctx context.Context) (int64, error)
}

// timelineStore is the part of the etcd client the counter's raise needs.
type timelineStore interface {
	Get(ctx context.Context, key string) (value []byte, modRevision int64, found bool, err error)
	PutIfRevision(ctx context.Context, key string, value []byte, modRevision int64) (bool, error)
}

// timelineHookState is auto.TimelineHookState of this node's Patroni
// container, "" when the engine does not find it.
func (a *Agent) timelineHookState(ctx context.Context) string {
	ct, err := a.eng.Find(ctx, a.postgresRef)
	if err != nil {
		return ""
	}
	return auto.TimelineHookState(ct)
}

// timelineHookReadTimeout bounds housekeeping's look at the Patroni
// container; a variable for tests.
var timelineHookReadTimeout = 3 * time.Second

// readTimelineHook is the timeline hook state for this node's record: ok is
// false when the engine did not answer, or did not answer with one container
// or none (then the record keeps what it said). A missing container is an
// answer: "", not known.
func (a *Agent) readTimelineHook(ctx context.Context) (state string, ok bool) {
	rctx, cancel := context.WithTimeout(ctx, timelineHookReadTimeout)
	defer cancel()
	ct, err := a.eng.Find(rctx, a.postgresRef)
	switch {
	case err == nil:
		return auto.TimelineHookState(ct), true
	case errors.Is(err, engine.ErrNotFound):
		return "", true
	default:
		return "", false
	}
}

// hookWatch is what the housekeeping loop remembers of the hook state it
// publishes. The loop's first look always runs a round.
type hookWatch struct {
	published string // what the last round published (or tried to)
}

// housekeepingTick decides one look of the housekeeping loop: whether a round
// runs (due: the periodic or an asked-for round), and the hook state it
// publishes. On a data node it reads the Patroni container once (its own
// timeout) and also runs a round when the state differs from what the last
// round published, "" included: one round per change, since the round
// records the state as published even when its write fails (the next
// periodic round writes it again). An engine that does not answer changes
// nothing: no round for it, and a round publishes the last state.
func (a *Agent) housekeepingTick(ctx context.Context, w *hookWatch, due bool) (hook string, run bool) {
	if a.am.witness {
		return "", due
	}
	state, ok := a.readTimelineHook(ctx)
	changed := ok && state != w.published
	if changed {
		a.log.Info("whether this node's Patroni reserves timeline numbers changed; publishing it in the node record",
			"was", hookOrUnknown(w.published), "now", hookOrUnknown(state))
	}
	if !due && !changed {
		return "", false
	}
	if ok {
		w.published = state
	}
	return w.published, true
}

func hookOrUnknown(s string) string {
	if s == "" {
		return "not known"
	}
	return s
}

// raiseTimelineReservation raises the cluster's timeline reservation to the
// highest timeline this node knows, when it is missing or lower: after a
// whole-etcd rebuild, a restore, or an upgrade from an image without the hook,
// the next promotion then still skips every number this node has seen.
func (a *Agent) raiseTimelineReservation(ctx context.Context, cl timelineStore) {
	tk, ok := a.postgres().(timelineKnower)
	if !ok {
		return
	}
	raised, before, err := raiseTimeline(ctx, tk, cl, auto.TimelineKey(a.cfg.Auto.Cluster), a.cfg.NodeID, a.now())
	switch {
	case err != nil:
		a.log.Debug("could not raise the timeline reservation", "error", err)
	case raised > 0:
		a.log.Info("raised the timeline reservation to the highest timeline this node knows", "timeline", raised,
			"before", before)
	}
}

// raiseTimeline writes the raise, in one transaction on the key's revision:
// it never lowers a number a promotion reserved meanwhile, and a lost race
// waits for the next round. raised is the number written, 0 for none; before
// the key's value before it.
func raiseTimeline(ctx context.Context, tk timelineKnower, cl timelineStore, key, self string, now time.Time) (raised int64, before string, err error) {
	known, err := tk.KnownTimeline(ctx)
	if err != nil {
		return 0, "", err
	}
	cur, rev, found, err := cl.Get(ctx, key)
	if err != nil {
		return 0, "", fmt.Errorf("read %s: %w", key, err)
	}
	rec, write := auto.TimelineRaise(cur, found, known, self, now)
	if !write {
		return 0, string(cur), nil
	}
	b, _ := json.Marshal(rec)
	if !found {
		rev = 0
	}
	ok, err := cl.PutIfRevision(ctx, key, b, rev)
	if err != nil || !ok {
		return 0, string(cur), err
	}
	return known, string(cur), nil
}

// timelineFacts gathers auto.TimelineFacts from one read of the reservation
// and the data nodes' records (kvs, keyed as timelineKeys returns them), the
// leader in Patroni's cluster view, and, when haveSelf, this node's own
// container (self, the hook state just read) instead of its record.
func timelineFacts(cfg config.Config, kvs map[string]etcdgw.KV, readErr error, cl patroni.Cluster, clErr error, self string, haveSelf bool) auto.TimelineFacts {
	f := auto.TimelineFacts{ReadErr: readErr, Hooks: map[string]string{}}
	if readErr == nil {
		if kv, ok := kvs[auto.TimelineKey(cfg.Auto.Cluster)]; ok {
			f.Record, f.Found = kv.Value, true
		}
	}
	if clErr == nil && cl.Leader != "" {
		f.Leader = cl.Leader
		for _, m := range cl.Members {
			if m.Name == cl.Leader {
				f.LeaderTL = m.Timeline
			}
		}
	}
	for _, m := range cfg.Auto.Members {
		if m.Role != config.RoleData {
			continue
		}
		if m.NodeID == cfg.NodeID && haveSelf {
			f.Hooks[m.NodeID] = self
			continue
		}
		f.Hooks[m.NodeID] = ""
		if kv, ok := kvs[NodeRecordPrefix(cfg.Auto.Cluster)+m.NodeID]; ok && readErr == nil {
			var r NodeRecord
			if json.Unmarshal(kv.Value, &r) == nil {
				f.Hooks[m.NodeID] = r.TimelineHook
				if r.Led != nil {
					if f.Led == nil {
						f.Led = map[string]auto.TimelineLed{}
					}
					f.Led[m.NodeID] = *r.Led
				}
				if r.TimelineHold != nil {
					if f.Holds == nil {
						f.Holds = map[string]auto.TimelineHold{}
					}
					f.Holds[m.NodeID] = *r.TimelineHold
				}
			}
		}
	}
	return f
}

// timelineKeys are the keys timelineFacts reads: the reservation and the data
// nodes' records, this node's only withSelf.
func timelineKeys(cfg config.Config, withSelf bool) []string {
	keys := []string{auto.TimelineKey(cfg.Auto.Cluster)}
	for _, m := range cfg.Auto.Members {
		if m.Role == config.RoleData && (withSelf || m.NodeID != cfg.NodeID) {
			keys = append(keys, NodeRecordPrefix(cfg.Auto.Cluster)+m.NodeID)
		}
	}
	return keys
}

// TimelineCheckKeys are the keys `auto check` reads for TimelineCheck.
func TimelineCheckKeys(cfg config.Config) []string { return timelineKeys(cfg, true) }

// TimelineCheck is `auto check`'s view of timeline numbers: what status
// shows, with every node's hook from its record.
func TimelineCheck(cfg config.Config, kvs map[string]etcdgw.KV, readErr error, cl patroni.Cluster, clErr error) auto.TimelineAssessment {
	return auto.AssessTimeline(timelineFacts(cfg, kvs, readErr, cl, clErr, "", false))
}

// ownTimelineFacts adds to f, status's facts on this node, what only this
// node knows: its own Led (a held node's own problem says it in full, so
// neither its Led nor its hold is repeated), and, on the leader, its exact
// timeline from its own Postgres.
func ownTimelineFacts(f *auto.TimelineFacts, self string, led *auto.TimelineLed, hold *auto.TimelineHold, leader bool, snap pgSnapshot) {
	if led != nil && hold == nil {
		if f.Led == nil {
			f.Led = map[string]auto.TimelineLed{}
		}
		f.Led[self] = *led
	}
	if s := snap.status; leader && snap.err == nil && s.Running && !s.InRecovery && s.WALTimeline > 0 {
		f.LeaderExactTL = int64(s.WALTimeline)
	}
}

// timelineStatus is TimelineStatus for f.
func timelineStatus(f auto.TimelineFacts) *TimelineStatus {
	as := auto.AssessTimeline(f)
	ts := &TimelineStatus{LeaderTimeline: f.LeaderTL, Hooks: f.Hooks, Level: as.Level, Message: as.Message}
	if f.Found && f.ReadErr == nil {
		if r, err := auto.ParseTimelineRecord(f.Record); err == nil {
			ts.Reserved, ts.ReservedBy = r.Timeline, r.Node
		}
	}
	return ts
}

// timelineProblem is the problem status reports for ts, "" for none.
func timelineProblem(ts *TimelineStatus) string {
	if ts == nil || ts.Level != auto.TimelineProblem {
		return ""
	}
	return ts.Message
}
