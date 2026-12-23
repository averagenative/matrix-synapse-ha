package auto

import (
	"fmt"
	"net"
	"strconv"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// Ports inside the Patroni container.
const (
	patroniRESTContainerPort = 8008
	postgresContainerPort    = 5432
)

// ClientHBALine lets Synapse and other clients connect. Patroni writes
// pg_hba.conf from its configuration on every start, so it replaces what the
// official image's initdb produced; this is the line that image adds.
const ClientHBALine = "host all all all scram-sha-256"

// PatroniConfig fills the Patroni configuration for this data node.
func PatroniConfig(cfg config.Config, s Secrets) (patroni.Config, error) {
	self, ok := cfg.Self()
	if !ok {
		return patroni.Config{}, fmt.Errorf("node_id %q is not listed in auto.members", cfg.NodeID)
	}
	if self.Role != config.RoleData {
		return patroni.Config{}, fmt.Errorf("node %s is a %s, and only data nodes run Patroni", self.NodeID, self.Role)
	}
	if err := s.Complete(); err != nil {
		return patroni.Config{}, err
	}
	hostPort := func(host string, port int) string { return net.JoinHostPort(host, strconv.Itoa(port)) }
	// This node's etcd first: Patroni tries the hosts in order.
	var hosts []string
	for _, ep := range cfg.Auto.Members {
		if ep.NodeID == self.NodeID {
			hosts = append([]string{hostPort(ep.Address, cfg.Auto.Etcd.ClientPort)}, hosts...)
		} else {
			hosts = append(hosts, hostPort(ep.Address, cfg.Auto.Etcd.ClientPort))
		}
	}
	p := cfg.Auto.Patroni
	pc := patroni.Config{
		Scope:                cfg.Auto.Cluster,
		Name:                 cfg.NodeID,
		DataDir:              cfg.Postgres.DataDir,
		RESTListen:           hostPort("0.0.0.0", patroniRESTContainerPort),
		RESTConnect:          hostPort(self.Address, p.RESTPort),
		RESTUsername:         s.PatroniRESTUser,
		RESTPassword:         s.PatroniRESTPassword,
		PGListen:             hostPort("0.0.0.0", postgresContainerPort),
		PGConnect:            cfg.Postgres.AdvertiseAddress,
		EtcdHosts:            hosts,
		EtcdCAFile:           PatroniRuntimeTLS + "/" + FileCACert,
		EtcdCertFile:         PatroniRuntimeTLS + "/" + FileCert,
		EtcdKeyFile:          PatroniRuntimeTLS + "/" + FileKey,
		Superuser:            cfg.Postgres.Superuser,
		ReplicationUser:      cfg.Postgres.ReplicationUser,
		ReplicationPassword:  s.ReplicationPassword,
		RewindUser:           s.RewindUser,
		RewindPassword:       s.RewindPassword,
		ExtraHBA:             []string{ClientHBALine},
		TTL:                  int(p.TTL.Seconds()),
		LoopWait:             int(p.LoopWait.Seconds()),
		RetryTimeout:         int(p.RetryTimeout.Seconds()),
		MaximumLagOnFailover: p.MaximumLagOnFailover,
		SynchronousMode:      cfg.Replication.Synchronous,
		WatchdogMode:         p.Watchdog,
	}
	params, err := ClusterParameters(cfg)
	if err != nil {
		return patroni.Config{}, err
	}
	pc.Parameters = params
	// Manual mode's slots: the standby of a cluster that moves from manual
	// mode keeps streaming from its slot until it is converted, and Patroni
	// would drop the slot as unknown (slots.py, _drop_incorrect_slots).
	// `synha auto finish-migration` drops them once both nodes run Patroni.
	for _, m := range cfg.Auto.Members {
		if m.Role == config.RoleData {
			pc.IgnoreSlots = append(pc.IgnoreSlots, postgres.SlotName(m.NodeID))
		}
	}
	return pc, pc.Validate()
}

// DefaultWALKeepSize is the wal_keep_size automatic mode renders when
// neither adopted-parameters.yaml nor auto.patroni.parameters sets
// wal_keep_size or wal_keep_segments (design D46). A node that Patroni
// rewinds after a failover replays WAL from the last checkpoint before it
// diverged from the leader, and what its own copy lacks it fetches from the
// leader. wal_keep_size is what makes the leader keep recent WAL whatever its
// slots hold: with Patroni's default of 128MB a busy leader recycled it, and
// the rewound node stayed starting for good (the degraded suite's SlowLink
// and ReplicaStuckStarting). Patroni takes wal_keep_size only from its
// dynamic configuration, so the value reaches a cluster when Patroni creates
// it from bootstrap.dcs; a cluster that exists already keeps what etcd holds.
const DefaultWALKeepSize = "1GB"

// ClusterParameters returns the Postgres parameters patroni.yml carries on
// this node, lowest precedence first: replication.max_slot_wal_keep_size,
// then the values `synha auto bootstrap adopt` read from the running primary
// (adopted-parameters.yaml, on the adopting node only), then
// auto.patroni.parameters. wal_keep_size is DefaultWALKeepSize unless one
// of those sets it, or sets wal_keep_segments, from which Patroni derives it.
func ClusterParameters(cfg config.Config) (map[string]string, error) {
	out := map[string]string{}
	if v := cfg.Replication.MaxSlotWALKeepSize; v != "" {
		out["max_slot_wal_keep_size"] = v
	}
	adopted, err := LoadAdopted(cfg.Auto.Dir)
	if err != nil {
		return nil, err
	}
	for k, v := range adopted.Parameters {
		out[k] = v
	}
	for k, v := range cfg.Auto.Patroni.Parameters {
		out[k] = v
	}
	_, size := out["wal_keep_size"]
	_, segments := out["wal_keep_segments"]
	if !size && !segments {
		out["wal_keep_size"] = DefaultWALKeepSize
	}
	return out, nil
}

// RenderPatroni returns the patroni.yml contents for this data node.
func RenderPatroni(cfg config.Config, s Secrets) ([]byte, error) {
	pc, err := PatroniConfig(cfg, s)
	if err != nil {
		return nil, err
	}
	return patroni.Render(pc)
}
