package auto

import (
	"fmt"
	"net"
	"strconv"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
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
		Watchdog:             false,
	}
	return pc, pc.Validate()
}

// RenderPatroni returns the patroni.yml contents for this data node.
func RenderPatroni(cfg config.Config, s Secrets) ([]byte, error) {
	pc, err := PatroniConfig(cfg, s)
	if err != nil {
		return nil, err
	}
	return patroni.Render(pc)
}
