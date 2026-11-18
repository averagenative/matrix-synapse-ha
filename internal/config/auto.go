package config

import (
	"fmt"
	"net"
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

// patroniAskAllowance is the time the agent allows itself to ask Patroni who
// leads, counted against the leader lock's remaining life.
const patroniAskAllowance = 2 * time.Second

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
// private address.
type AutoEtcd struct {
	ClientPort int `yaml:"client_port"`
	PeerPort   int `yaml:"peer_port"`
}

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
	// PollInterval is how often the agent asks Patroni who leads.
	PollInterval time.Duration `yaml:"poll_interval"`
	// HandoverAfterRestarts hands leadership to the other data node when
	// Synapse stays unhealthy here after this many restarts while that
	// node is healthy and caught up. Zero disables it.
	HandoverAfterRestarts int `yaml:"handover_after_restarts"`
}

func defaultAuto() Auto {
	return Auto{
		Cluster: "synha",
		Dir:     "/etc/synha/auto",
		Etcd:    AutoEtcd{ClientPort: 2379, PeerPort: 2380},
		Patroni: AutoPatroni{
			RESTPort:              8009,
			TTL:                   30 * time.Second,
			LoopWait:              10 * time.Second,
			RetryTimeout:          10 * time.Second,
			MaximumLagOnFailover:  16 << 20,
			PollInterval:          time.Second,
			HandoverAfterRestarts: 3,
		},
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

// SynapseStopMargin is how long Synapse may take to stop in automatic mode:
// the part of the lock's life that is left after Patroni has noticed that it
// cannot renew the lock and has stopped retrying.
func (c Config) SynapseStopMargin() time.Duration {
	p := c.Auto.Patroni
	return p.TTL - p.LoopWait - p.RetryTimeout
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
	if p.HandoverAfterRestarts < 0 {
		add("auto.patroni.handover_after_restarts must not be negative")
	}
	// Synapse must be down before the lock can expire for the other side:
	// the agent needs one poll to notice, a couple of seconds to ask
	// Patroni, and then the stop timeout.
	if c.Mode == ModeAuto && c.Synapse.StopTimeout+p.PollInterval+patroniAskAllowance >= c.SynapseStopMargin() {
		add("synapse.stop_timeout (%s) + auto.patroni.poll_interval (%s) + %s to ask Patroni must be shorter than "+
			"auto.patroni.ttl - loop_wait - retry_timeout (%s): Synapse has to be stopped before the leader lock can expire. "+
			"Lower synapse.stop_timeout or raise auto.patroni.ttl",
			c.Synapse.StopTimeout, p.PollInterval, patroniAskAllowance, c.SynapseStopMargin())
	}
}
