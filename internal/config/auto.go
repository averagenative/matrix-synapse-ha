package config

import (
	"fmt"
	"net"
	"path"
	"strconv"
	"strings"
	"time"
)

// Modes select the agent's control loop.
const (
	// ModeManual is two data nodes with operator-driven failover.
	ModeManual = "manual"
	// ModeAuto is two data nodes and a witness: Patroni holds a leader lock
	// in etcd and the agent runs Synapse where the lock is.
	ModeAuto = "auto"
	// ModeWitness is the third voter: it runs etcd and nothing else.
	ModeWitness = "witness"
)

// ServeLeaseSlack is the time the serving lease (design D20) leaves for the
// engine on top of Synapse's stop timeout: a leader starts stopping Synapse
// this long plus the stop timeout before its lease ends.
const ServeLeaseSlack = 2 * time.Second

// Member roles in automatic mode.
const (
	RoleData    = "data"
	RoleWitness = "witness"
)

// Auto configures automatic mode. It is ignored in manual mode.
type Auto struct {
	// Cluster names the cluster: it is etcd's cluster token and Patroni's
	// scope, and part of the keys synha writes to etcd.
	Cluster string `yaml:"cluster"`
	// Members are the three nodes: two with role data and one witness.
	// Every node lists the same three.
	Members []Member `yaml:"members"`
	// Dir is where the cluster material is written: certificates, the etcd
	// environment file and patroni.yml. The etcd and Patroni containers
	// mount parts of it.
	Dir     string      `yaml:"dir"`
	Etcd    AutoEtcd    `yaml:"etcd"`
	Patroni AutoPatroni `yaml:"patroni"`
	// ServeLease is how long one confirmation of the leader record in the
	// store lets Synapse run (design D20). A leader that cannot confirm the
	// record again stops Synapse before the lease ends, and a node that takes
	// over from a leader that did not hand over waits this long plus two
	// seconds before it starts Synapse.
	ServeLease time.Duration `yaml:"serve_lease"`
	// FencePostgres makes the agent the database's software watchdog
	// (design D21): it kills the local Postgres container when the leader
	// lock has passed to the other node, or is about to expire, while the
	// local Postgres may still accept writes.
	FencePostgres bool `yaml:"fence_postgres"`
}

// Member is one node of an automatic-mode cluster.
type Member struct {
	NodeID string `yaml:"node_id"`
	// Address is the node's address on the private link, without a port.
	Address string `yaml:"address"`
	// Role is data or witness.
	Role string `yaml:"role"`
}

// AutoEtcd are the ports every member's etcd is published on, on its
// private address, and where its raft leadership is kept.
type AutoEtcd struct {
	ClientPort int `yaml:"client_port"`
	PeerPort   int `yaml:"peer_port"`
	// PlaceLeader is where the serving node's agent keeps etcd's raft
	// leadership (design D43): PlaceStandby, PlaceServing or PlaceOff.
	PlaceLeader string `yaml:"place_leader"`
}

// The choices of auto.etcd.place_leader (design D43). With either of the
// first two, the serving node's agent never leaves leadership on the
// witness's member while a data node's member can lead, so the loss of the
// witness costs no etcd election.
const (
	// PlaceStandby keeps leadership on the standby's member while it is
	// healthy and caught up, else on the serving node's own: the loss of
	// the serving node costs no election (the shorter failover), and the
	// loss of the standby does.
	PlaceStandby = "standby"
	// PlaceServing keeps leadership on the serving node's own member while
	// it is healthy and caught up, else on the standby's: the loss of the
	// standby costs no election, and the loss of the serving node does
	// (the longer failover).
	PlaceServing = "serving"
	// PlaceOff leaves leadership wherever etcd's elections put it.
	PlaceOff = "off"
)

// AutoPatroni configures Patroni and how the agent follows it.
type AutoPatroni struct {
	// URL is this node's Patroni REST API as the agent reaches it. Empty
	// means http://<postgres.container>:8008.
	URL string `yaml:"url"`
	// RESTPort is the port on the private address where other members
	// reach this node's Patroni REST API.
	RESTPort int `yaml:"rest_port"`
	// TTL is how long the leader lock lives without renewal, LoopWait how
	// often Patroni runs, RetryTimeout how long it retries the store and
	// Postgres. Patroni requires loop_wait + 2*retry_timeout <= ttl.
	TTL          time.Duration `yaml:"ttl"`
	LoopWait     time.Duration `yaml:"loop_wait"`
	RetryTimeout time.Duration `yaml:"retry_timeout"`
	// MaximumLagOnFailover is how far behind, in bytes, a standby may be
	// and still be promoted automatically.
	MaximumLagOnFailover int64 `yaml:"maximum_lag_on_failover"`
	// DemoteStopMargin bounds the shutdown of a primary whose Patroni
	// demotes it because it cannot reach the store (design D50). Patroni
	// does not renew the leader lock during that shutdown, and Postgres
	// waits in it until the standby has received all the WAL. When the
	// shutdown checkpoint is written and the lock this node holds has this
	// little left, the agent ends the wait with an immediate shutdown, so
	// that Patroni can start Postgres again and renew the lock before it
	// lapses. Zero turns it off; it applies only with FencePostgres.
	DemoteStopMargin time.Duration `yaml:"demote_stop_margin"`
	// PollInterval is how often the agent asks Patroni who leads.
	PollInterval time.Duration `yaml:"poll_interval"`
	// HandoverAfterRestarts hands leadership to the other data node when
	// Synapse stays unhealthy here after this many restarts while that
	// node is healthy and caught up. Zero disables it.
	HandoverAfterRestarts int `yaml:"handover_after_restarts"`
	// Watchdog is Patroni's own watchdog mode: off, automatic (use
	// /dev/watchdog when Patroni can open it) or required (Patroni does not
	// lead without it). The container needs the device passed in.
	Watchdog string `yaml:"watchdog"`
	// Parameters are Postgres parameters for the whole cluster, such as
	// max_connections or shared_buffers. They are rendered into patroni.yml:
	// into the dynamic configuration Patroni writes to etcd when it creates
	// the cluster, and, except Patroni's command-line options, into the local
	// parameters. Values are strings in Postgres syntax. Both data nodes must
	// list the same values; enrolment refuses otherwise.
	Parameters map[string]string `yaml:"parameters"`
}

// DefaultDemoteStopMargin is auto.patroni.demote_stop_margin's default (D50):
// a Patroni that cannot reach the store demotes about 23 s after its last
// renewal of a 30 s lock, so about 7 s are left; 8 s cuts the wait as soon as
// the shutdown checkpoint is written, which leaves the restart and Patroni's
// next renewal all the time there is.
const DefaultDemoteStopMargin = 8 * time.Second

// Patroni watchdog modes.
const (
	WatchdogOff       = "off"
	WatchdogAutomatic = "automatic"
	WatchdogRequired  = "required"
)

func defaultAuto() Auto {
	return Auto{
		Cluster: "synha",
		Dir:     "/etc/synha/auto",
		Etcd:    AutoEtcd{ClientPort: 2379, PeerPort: 2380, PlaceLeader: PlaceStandby},
		Patroni: AutoPatroni{
			RESTPort:              8009,
			TTL:                   30 * time.Second,
			LoopWait:              10 * time.Second,
			RetryTimeout:          10 * time.Second,
			MaximumLagOnFailover:  16 << 20,
			DemoteStopMargin:      DefaultDemoteStopMargin,
			PollInterval:          time.Second,
			HandoverAfterRestarts: 3,
			Watchdog:              WatchdogOff,
		},
		// What is left of the lease after the stop budget is how long the
		// agent rides out etcd being unreadable: with stop_timeout 5s that
		// is 13s, more than etcd's worst-case leader election (twice the 5s
		// election timeout).
		ServeLease:    20 * time.Second,
		FencePostgres: true,
	}
}

// Self returns this node's entry in auto.members.
func (c Config) Self() (Member, bool) {
	for _, m := range c.Auto.Members {
		if m.NodeID == c.NodeID {
			return m, true
		}
	}
	return Member{}, false
}

// OtherData returns the data member that is not this node. On a witness it
// returns the first data member.
func (c Config) OtherData() (Member, bool) {
	for _, m := range c.Auto.Members {
		if m.Role == RoleData && m.NodeID != c.NodeID {
			return m, true
		}
	}
	return Member{}, false
}

// Witness returns the witness member.
func (c Config) Witness() (Member, bool) {
	for _, m := range c.Auto.Members {
		if m.Role == RoleWitness {
			return m, true
		}
	}
	return Member{}, false
}

// EtcdEndpoints returns every member's etcd client URL, this node's first.
func (c Config) EtcdEndpoints() []string {
	var self, others []string
	for _, m := range c.Auto.Members {
		u := "https://" + net.JoinHostPort(m.Address, strconv.Itoa(c.Auto.Etcd.ClientPort))
		if m.NodeID == c.NodeID {
			self = append(self, u)
		} else {
			others = append(others, u)
		}
	}
	return append(self, others...)
}

// PatroniURL returns the local Patroni REST API URL.
func (c Config) PatroniURL() string {
	if c.Auto.Patroni.URL != "" {
		return strings.TrimRight(c.Auto.Patroni.URL, "/")
	}
	return "http://" + c.Postgres.Container + ":8008"
}

// SynapseStopBudget is how long before the end of its serving lease a leader
// starts stopping Synapse: the stop timeout as the engine applies it (rounded
// up to a whole second, at least one) plus ServeLeaseSlack.
func (c Config) SynapseStopBudget() time.Duration {
	return CeilSecond(c.Synapse.StopTimeout) + ServeLeaseSlack
}

// StoreReadBudgetMin and StoreReadBudgetMax bound StoreReadBudget. The
// maximum is etcd's election timeout: a read that takes longer is answered
// by a cluster that is electing a leader, not by a slow link.
// StoreReadSlack is what the budget leaves for scheduling.
const (
	StoreReadBudgetMin = time.Second
	StoreReadBudgetMax = 5 * time.Second
	StoreReadSlack     = 500 * time.Millisecond
)

// StoreReadBudget is how long the agent lets one read of the store (etcd)
// take before it counts it as failed, and so how long each attempt on one
// member may wait (design "Timing budget"). One confirmation of the leader
// record lets Synapse run auto.serve_lease minus SynapseStopBudget; the tick
// reads every auto.patroni.poll_interval. The budget is a third of that run
// after two poll intervals and StoreReadSlack, so that a read that fails
// after its whole budget, between two that take theirs, still renews the
// serving lease before the stop begins:
//
//	budget + interval + budget + interval + budget + slack <= lease - stop budget
//
// With the defaults (20 s, 5 s stop timeout so a 7 s stop budget, 1 s):
// (13 s - 2 s - 0.5 s) / 3 = 3.5 s. A slow read never lengthens the lease,
// which counts from the read's start (D20). Below 5.5 s of lease after the
// stop budget, the minimum (1 s) applies and one failed read can stop
// Synapse. The witness runs no Synapse, so nothing of its lease goes to a
// stop: its reads get the maximum with the default lease.
func (c Config) StoreReadBudget() time.Duration {
	poll := c.Auto.Patroni.PollInterval
	if poll <= 0 {
		poll = time.Second
	}
	stop := c.SynapseStopBudget()
	if c.Mode == ModeWitness {
		stop = 0
	}
	b := (c.Auto.ServeLease - stop - 2*poll - StoreReadSlack) / 3
	return min(max(b, StoreReadBudgetMin), StoreReadBudgetMax).Truncate(10 * time.Millisecond)
}

// CeilSecond rounds d up to a whole second, with a minimum of one second, as
// the engines apply a stop timeout.
func CeilSecond(d time.Duration) time.Duration {
	if r := d % time.Second; r != 0 {
		d += time.Second - r
	}
	return max(d, time.Second)
}

// validateAuto checks mode and, outside manual mode, the auto section.
func (c Config) validateAuto(add func(format string, args ...any)) {
	switch c.Mode {
	case ModeManual, "":
		return
	case ModeAuto, ModeWitness:
	default:
		add("mode %q must be %s, %s or %s", c.Mode, ModeManual, ModeAuto, ModeWitness)
		return
	}
	a := c.Auto
	if strings.TrimSpace(a.Cluster) == "" || strings.ContainsAny(a.Cluster, " \t\n/") {
		add("auto.cluster %q must be a name without whitespace or /", a.Cluster)
	}
	if a.Dir == "" {
		add("auto.dir is required")
	}
	for name, port := range map[string]int{
		"auto.etcd.client_port": a.Etcd.ClientPort, "auto.etcd.peer_port": a.Etcd.PeerPort,
		"auto.patroni.rest_port": a.Patroni.RESTPort,
	} {
		if port < 1 || port > 65535 {
			add("%s %d must be a port number", name, port)
		}
	}

	if len(a.Members) != 3 {
		add("auto.members must list exactly three nodes (two with role %s and one %s), found %d",
			RoleData, RoleWitness, len(a.Members))
	}
	ids, addrs := map[string]bool{}, map[string]bool{}
	data, witness := 0, 0
	for i, m := range a.Members {
		at := fmt.Sprintf("auto.members[%d]", i)
		switch {
		case strings.TrimSpace(m.NodeID) == "" || strings.ContainsAny(m.NodeID, " \t\n/=;,"):
			add("%s.node_id %q must not be empty or contain whitespace or any of / = ; ,", at, m.NodeID)
		case ids[m.NodeID]:
			add("%s.node_id %q is listed twice", at, m.NodeID)
		}
		ids[m.NodeID] = true
		switch {
		case m.Address == "":
			add("%s.address is required", at)
		case checkPrivateAddress(m.Address) != nil:
			add("%s.address %q: %v", at, m.Address, checkPrivateAddress(m.Address))
		case addrs[m.Address]:
			add("%s.address %q is listed twice; every member needs its own address", at, m.Address)
		}
		addrs[m.Address] = true
		switch m.Role {
		case RoleData:
			data++
		case RoleWitness:
			witness++
		default:
			add("%s.role %q must be %s or %s", at, m.Role, RoleData, RoleWitness)
		}
	}
	if len(a.Members) == 3 && (data != 2 || witness != 1) {
		add("auto.members needs two nodes with role %s and one with role %s, found %d and %d",
			RoleData, RoleWitness, data, witness)
	}
	if self, ok := c.Self(); !ok {
		add("node_id %q is not listed in auto.members", c.NodeID)
	} else {
		want := RoleData
		if c.Mode == ModeWitness {
			want = RoleWitness
		}
		if self.Role != want {
			add("mode is %s but auto.members lists %q with role %s", c.Mode, c.NodeID, self.Role)
		}
		if c.PrivateAddress != "" && self.Address != c.PrivateAddress {
			add("private_address %q differs from this node's address %q in auto.members", c.PrivateAddress, self.Address)
		}
	}

	p := a.Patroni
	switch {
	case p.TTL < 20*time.Second:
		add("auto.patroni.ttl %s must be at least 20s", p.TTL)
	case p.LoopWait < time.Second:
		add("auto.patroni.loop_wait %s must be at least 1s", p.LoopWait)
	case p.RetryTimeout < 3*time.Second:
		add("auto.patroni.retry_timeout %s must be at least 3s", p.RetryTimeout)
	case p.LoopWait+2*p.RetryTimeout > p.TTL:
		add("auto.patroni: loop_wait (%s) + 2 x retry_timeout (%s) must not exceed ttl (%s)", p.LoopWait, p.RetryTimeout, p.TTL)
	}
	for name, d := range map[string]time.Duration{
		"auto.patroni.ttl": p.TTL, "auto.patroni.loop_wait": p.LoopWait, "auto.patroni.retry_timeout": p.RetryTimeout,
	} {
		if d%time.Second != 0 {
			add("%s %s must be a whole number of seconds", name, d)
		}
	}
	if p.PollInterval <= 0 {
		add("auto.patroni.poll_interval must be positive")
	}
	if p.MaximumLagOnFailover < 0 {
		add("auto.patroni.maximum_lag_on_failover must not be negative")
	}
	// The lock's remaining life is read in whole seconds, and a margin of a
	// whole ttl or more would cut every such shutdown however long the lock
	// has left (D50).
	if p.DemoteStopMargin < 0 || p.DemoteStopMargin%time.Second != 0 || (p.DemoteStopMargin > 0 && p.DemoteStopMargin >= p.TTL) {
		add("auto.patroni.demote_stop_margin %s must be 0 (off) or a whole number of seconds below auto.patroni.ttl (%s)",
			p.DemoteStopMargin, p.TTL)
	}
	if p.HandoverAfterRestarts < 0 {
		add("auto.patroni.handover_after_restarts must not be negative")
	}
	switch p.Watchdog {
	case WatchdogOff, WatchdogAutomatic, WatchdogRequired:
	default:
		add("auto.patroni.watchdog %q must be %s, %s or %s", p.Watchdog, WatchdogOff, WatchdogAutomatic, WatchdogRequired)
	}
	switch a.Etcd.PlaceLeader {
	case PlaceStandby, PlaceServing, PlaceOff:
	default:
		add("auto.etcd.place_leader %q must be %s, %s or %s", a.Etcd.PlaceLeader, PlaceStandby, PlaceServing, PlaceOff)
	}
	if a.ServeLease%time.Second != 0 || a.ServeLease < 5*time.Second {
		add("auto.serve_lease %s must be a whole number of seconds, at least 5s", a.ServeLease)
	}
	// The serving lease (D20): a leader begins to stop Synapse the stop
	// timeout plus two seconds before its lease ends, and that point has to
	// leave at least two seconds after the confirmation that began the lease.
	if c.Mode == ModeAuto && (c.Synapse.LeaseDir == "" || !path.IsAbs(c.Synapse.LeaseDir)) {
		add("synapse.lease_dir (%q) must be an absolute path: in automatic mode the agent writes Synapse's serving lease there "+
			"for the lease watcher in the Synapse container (design D39)", c.Synapse.LeaseDir)
	}
	if c.Mode == ModeAuto && c.SynapseStopBudget()+2*time.Second >= a.ServeLease {
		add("synapse.stop_timeout (%s, %s as the engine applies it) + 4s must be shorter than auto.serve_lease (%s): "+
			"a leader that cannot confirm its leadership has to stop Synapse before its lease ends. "+
			"Lower synapse.stop_timeout or raise auto.serve_lease",
			c.Synapse.StopTimeout, CeilSecond(c.Synapse.StopTimeout), a.ServeLease)
	}
}
