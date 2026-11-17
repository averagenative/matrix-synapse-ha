package fencing

import (
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

const (
	me    = "node-a"
	other = "node-b"
)

func leader(epoch uint64) leadership.State {
	return leadership.State{NodeID: me, Role: leadership.RoleLeader, Epoch: epoch}
}

func peer(role leadership.Role, epoch uint64) Peer {
	return Peer{Reachable: true, NodeID: other, Role: role, Epoch: epoch}
}

var (
	peerDown = Peer{}
	noRecord = Record{}
)

func independent(node string, epoch uint64) Record {
	return Record{Readable: true, Independent: true, NodeID: node, Epoch: epoch}
}

// relayed is a record that only repeats the peer's claim (proxy backend).
func relayed(node string, epoch uint64) Record {
	return Record{Readable: true, Independent: false, NodeID: node, Epoch: epoch}
}

func TestCheckStart(t *testing.T) {
	tests := []struct {
		name        string
		self        leadership.State
		peer        Peer
		rec         Record
		policy      Policy
		want        Action
		wantEpoch   uint64
		unconfirmed bool
		conflict    bool
	}{
		// Spec: "Peer confirms no higher epoch".
		{name: "peer standby at same epoch", self: leader(5), peer: peer(leadership.RoleStandby, 5), rec: noRecord, policy: PolicyStayDown, want: Serve},
		{name: "peer standby at lower epoch", self: leader(5), peer: peer(leadership.RoleStandby, 4), rec: noRecord, policy: PolicyStayDown, want: Serve},
		{name: "peer demoting at same epoch", self: leader(5), peer: peer(leadership.RoleDemoting, 5), rec: noRecord, policy: PolicyStayDown, want: Serve},
		{name: "peer uninitialized", self: leader(1), peer: peer(leadership.RoleUninitialized, 0), rec: noRecord, policy: PolicyStayDown, want: Serve},

		// Spec: "Peer reports a higher epoch".
		{name: "peer leader at higher epoch", self: leader(5), peer: peer(leadership.RoleLeader, 6), rec: noRecord, policy: PolicyStayDown, want: Demote, wantEpoch: 6},
		{name: "peer standby at higher epoch", self: leader(5), peer: peer(leadership.RoleStandby, 7), rec: noRecord, policy: PolicyStart, want: Demote, wantEpoch: 7},
		{name: "higher epoch beats start policy", self: leader(5), peer: peer(leadership.RoleLeader, 6), rec: noRecord, policy: PolicyStart, want: Demote, wantEpoch: 6},

		// Spec: "Nothing reachable with the default setting" / "with start allowed".
		{name: "nothing reachable, stay-down", self: leader(5), peer: peerDown, rec: noRecord, policy: PolicyStayDown, want: Wait},
		{name: "nothing reachable, start", self: leader(5), peer: peerDown, rec: noRecord, policy: PolicyStart, want: Serve, unconfirmed: true},

		// Spec (DNS backend): independent record confirms or supersedes.
		{name: "independent record names me", self: leader(5), peer: peerDown, rec: independent(me, 5), policy: PolicyStayDown, want: Serve},
		{name: "independent record shows higher epoch", self: leader(5), peer: peerDown, rec: independent(other, 6), policy: PolicyStayDown, want: Demote, wantEpoch: 6},
		{name: "independent record higher even with start policy", self: leader(5), peer: peerDown, rec: independent(other, 6), policy: PolicyStart, want: Demote, wantEpoch: 6},
		{name: "independent record names other at my epoch", self: leader(5), peer: peerDown, rec: independent(other, 5), policy: PolicyStart, want: Wait, conflict: true},
		{name: "independent record is older than me", self: leader(5), peer: peerDown, rec: independent(other, 4), policy: PolicyStayDown, want: Wait},
		{name: "independent record older, start policy", self: leader(5), peer: peerDown, rec: independent(me, 4), policy: PolicyStart, want: Serve, unconfirmed: true},

		// A relayed record is not confirmation on its own.
		{name: "relayed record naming me does not confirm", self: leader(5), peer: peerDown, rec: relayed(me, 5), policy: PolicyStayDown, want: Wait},
		{name: "relayed record with higher epoch still demotes", self: leader(5), peer: peerDown, rec: relayed(other, 6), policy: PolicyStayDown, want: Demote, wantEpoch: 6},

		// The higher of several sources wins.
		{name: "record higher than peer", self: leader(5), peer: peer(leadership.RoleStandby, 5), rec: independent(other, 8), policy: PolicyStayDown, want: Demote, wantEpoch: 8},
		{name: "peer higher than record", self: leader(5), peer: peer(leadership.RoleLeader, 9), rec: independent(me, 5), policy: PolicyStayDown, want: Demote, wantEpoch: 9},

		// Same-epoch dual claim.
		{name: "peer leader at same epoch", self: leader(5), peer: peer(leadership.RoleLeader, 5), rec: noRecord, policy: PolicyStart, want: Wait, conflict: true},

		// Only a leader is ever told to serve.
		{name: "standby", self: leadership.State{NodeID: me, Role: leadership.RoleStandby, Epoch: 5}, peer: peer(leadership.RoleStandby, 5), rec: independent(me, 5), policy: PolicyStart, want: Wait},
		{name: "demoting", self: leadership.State{NodeID: me, Role: leadership.RoleDemoting, Epoch: 5}, peer: peerDown, rec: noRecord, policy: PolicyStart, want: Wait},
		{name: "uninitialized", self: leadership.State{NodeID: me, Role: leadership.RoleUninitialized}, peer: peerDown, rec: noRecord, policy: PolicyStart, want: Wait},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := CheckStart(tt.self, tt.peer, tt.rec, tt.policy)
			if d.Action != tt.want {
				t.Fatalf("action = %s, want %s (reason: %s)", d.Action, tt.want, d.Reason)
			}
			if d.Action == Demote && d.Epoch != tt.wantEpoch {
				t.Errorf("epoch = %d, want %d", d.Epoch, tt.wantEpoch)
			}
			if d.Unconfirmed != tt.unconfirmed {
				t.Errorf("unconfirmed = %v, want %v", d.Unconfirmed, tt.unconfirmed)
			}
			if d.Conflict != tt.conflict {
				t.Errorf("conflict = %v, want %v", d.Conflict, tt.conflict)
			}
			if d.Reason == "" {
				t.Error("every decision must carry a reason for status output")
			}
		})
	}
}

func TestCheckRunning(t *testing.T) {
	tests := []struct {
		name      string
		self      leadership.State
		peer      Peer
		rec       Record
		want      Action
		wantEpoch uint64
		conflict  bool
	}{
		// Spec: "Standby goes offline" - the leader continues.
		{name: "peer unreachable", self: leader(5), peer: peerDown, rec: noRecord, want: Serve},
		{name: "peer and record unreachable", self: leader(5), peer: peerDown, rec: Record{}, want: Serve},
		{name: "peer healthy standby", self: leader(5), peer: peer(leadership.RoleStandby, 5), rec: noRecord, want: Serve},
		{name: "stale record does not stop a leader", self: leader(5), peer: peerDown, rec: independent(other, 4), want: Serve},

		// Spec: "Partition heals after a forced promotion".
		{name: "peer leader at higher epoch", self: leader(5), peer: peer(leadership.RoleLeader, 6), rec: noRecord, want: Demote, wantEpoch: 6},
		// Spec (DNS backend): "Forced promotion during a partition".
		{name: "record shows higher epoch, peer unreachable", self: leader(5), peer: peerDown, rec: independent(other, 6), want: Demote, wantEpoch: 6},

		{name: "peer leader at same epoch keeps serving but flags conflict", self: leader(5), peer: peer(leadership.RoleLeader, 5), rec: noRecord, want: Serve, conflict: true},
		{name: "non-leader never serves", self: leadership.State{NodeID: me, Role: leadership.RoleDemoting, Epoch: 5}, peer: peerDown, rec: noRecord, want: Wait},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := CheckRunning(tt.self, tt.peer, tt.rec)
			if d.Action != tt.want {
				t.Fatalf("action = %s, want %s (reason: %s)", d.Action, tt.want, d.Reason)
			}
			if d.Action == Demote && d.Epoch != tt.wantEpoch {
				t.Errorf("epoch = %d, want %d", d.Epoch, tt.wantEpoch)
			}
			if d.Conflict != tt.conflict {
				t.Errorf("conflict = %v, want %v", d.Conflict, tt.conflict)
			}
		})
	}
}

func TestCheckPromote(t *testing.T) {
	standby := leadership.State{NodeID: me, Role: leadership.RoleStandby, Epoch: 5}
	tests := []struct {
		name          string
		self          leadership.State
		peer          Peer
		rec           Record
		confirmedDown bool
		want          PromoteAction
		wantEpoch     uint64
	}{
		// Spec: "Old leader reachable".
		{name: "leader reachable", self: standby, peer: peer(leadership.RoleLeader, 5), want: PromoteDemotePeer, wantEpoch: 5},
		// Spec: "Old leader unreachable without confirmation".
		{name: "leader unreachable, no confirmation", self: standby, peer: peerDown, want: PromoteNeedConfirmation, wantEpoch: 5},
		{name: "leader unreachable, confirmed", self: standby, peer: peerDown, confirmedDown: true, want: PromoteProceed, wantEpoch: 5},
		// Confirmation is not needed, and not a shortcut, when the peer answers.
		{name: "reachable leader is demoted even if operator said down", self: standby, peer: peer(leadership.RoleLeader, 5), confirmedDown: true, want: PromoteDemotePeer, wantEpoch: 5},
		{name: "peer reachable and not leader", self: standby, peer: peer(leadership.RoleDemoting, 5), want: PromoteProceed, wantEpoch: 5},

		// The new epoch must exceed everything known.
		{name: "peer ahead", self: standby, peer: peer(leadership.RoleLeader, 8), want: PromoteDemotePeer, wantEpoch: 8},
		{name: "record ahead", self: standby, peer: peerDown, rec: independent(other, 9), confirmedDown: true, want: PromoteProceed, wantEpoch: 9},

		// Recovering a node that crashed mid-switchover.
		{name: "demoting node can be promoted", self: leadership.State{NodeID: me, Role: leadership.RoleDemoting, Epoch: 5}, peer: peerDown, confirmedDown: true, want: PromoteProceed, wantEpoch: 5},

		// Spec: "Promote on the leader".
		{name: "already leader", self: leader(5), peer: peerDown, confirmedDown: true, want: PromoteRefuse, wantEpoch: 5},
		{name: "uninitialized", self: leadership.State{NodeID: me, Role: leadership.RoleUninitialized}, peer: peerDown, confirmedDown: true, want: PromoteRefuse},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := CheckPromote(tt.self, tt.peer, tt.rec, tt.confirmedDown)
			if d.Action != tt.want {
				t.Fatalf("action = %d, want %d (reason: %s)", d.Action, tt.want, d.Reason)
			}
			if d.ClusterEpoch != tt.wantEpoch {
				t.Errorf("cluster epoch = %d, want %d", d.ClusterEpoch, tt.wantEpoch)
			}
			if d.Reason == "" {
				t.Error("decision must carry a reason")
			}
		})
	}
}

// No combination of inputs may tell a node to serve unless its own state
// says leader, and none may let it serve when a higher epoch is visible.
func TestNeverServeWhenSuperseded(t *testing.T) {
	roles := []leadership.Role{leadership.RoleUninitialized, leadership.RoleLeader, leadership.RoleStandby, leadership.RoleDemoting}
	epochs := []uint64{0, 4, 5, 6}
	nodes := []string{"", me, other}

	var peers []Peer
	peers = append(peers, peerDown)
	for _, r := range roles {
		for _, e := range epochs {
			peers = append(peers, peer(r, e))
		}
	}
	var recs []Record
	recs = append(recs, noRecord)
	for _, ind := range []bool{true, false} {
		for _, n := range nodes {
			for _, e := range epochs {
				recs = append(recs, Record{Readable: true, Independent: ind, NodeID: n, Epoch: e})
			}
		}
	}

	for _, role := range roles {
		self := leadership.State{NodeID: me, Role: role, Epoch: 5}
		for _, p := range peers {
			for _, r := range recs {
				seen := highest(p, r)
				for _, policy := range []Policy{PolicyStayDown, PolicyStart} {
					for name, d := range map[string]Decision{
						"start":   CheckStart(self, p, r, policy),
						"running": CheckRunning(self, p, r),
					} {
						if d.Action == Serve && role != leadership.RoleLeader {
							t.Fatalf("%s: role %s told to serve (peer %+v, record %+v)", name, role, p, r)
						}
						if d.Action == Serve && seen > self.Epoch {
							t.Fatalf("%s: told to serve at epoch 5 although epoch %d is visible (peer %+v, record %+v)", name, seen, p, r)
						}
						if d.Action == Demote && d.Epoch <= self.Epoch {
							t.Fatalf("%s: demote to epoch %d, not above own epoch", name, d.Epoch)
						}
					}
				}
			}
		}
	}
}
