package auto

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// Bootstrap designation (the start guard of the Patroni image,
// deploy/images/postgres-patroni/synha-guard.py, reads it). While etcd holds
// no cluster, Patroni starts only on the node this key names. The guard and
// this file must agree on the key and the JSON fields.

// Designation modes.
const (
	// DesignateNew lets the node create a new database (initdb). Its data
	// directory must be empty.
	DesignateNew = "new"
	// DesignateAdopt lets the node adopt its existing primary data directory,
	// with the system identifier in the designation.
	DesignateAdopt = "adopt"
	// DesignateRestore lets the node create the cluster again from its data
	// directory after etcd lost its data, also when that directory is a
	// standby's (Patroni demotes a primary that loses etcd).
	DesignateRestore = "restore"
)

// DefaultDesignationTTL is how long a designation stays valid.
const DefaultDesignationTTL = time.Hour

// Designation is the value of BootstrapKey.
type Designation struct {
	Node string `json:"node"`
	Mode string `json:"mode"`
	// SysID is the system identifier of the data an adoption must find.
	SysID       string `json:"sysid,omitempty"`
	ExpiresUnix int64  `json:"expires_unix"`
	Expires     string `json:"expires"`
	By          string `json:"by"`
	Created     string `json:"created"`
}

// NewDesignation returns a designation of node for mode, valid for ttl.
func NewDesignation(node, mode, sysid, by string, now time.Time, ttl time.Duration) Designation {
	exp := now.Add(ttl).UTC()
	return Designation{
		Node: node, Mode: mode, SysID: sysid,
		ExpiresUnix: exp.Unix(), Expires: exp.Format(time.RFC3339),
		By: by, Created: now.UTC().Format(time.RFC3339),
	}
}

// Expired reports whether the designation is no longer valid at now.
func (d Designation) Expired(now time.Time) bool { return d.ExpiresUnix <= now.Unix() }

// Marshal returns the designation as etcd stores it.
func (d Designation) Marshal() []byte {
	b, _ := json.Marshal(d)
	return b
}

// ParseDesignation reads a designation from etcd.
func ParseDesignation(b []byte) (Designation, error) {
	var d Designation
	if err := json.Unmarshal(b, &d); err != nil {
		return d, fmt.Errorf("the bootstrap designation is unreadable: %w", err)
	}
	return d, nil
}

// BootstrapKey is the designation's key in etcd.
func BootstrapKey(cluster string) string { return "/synha/" + cluster + "/bootstrap" }

// PatroniNamespace is Patroni's default etcd namespace; the rendered
// patroni.yml does not change it.
const PatroniNamespace = "/service"

// InitializeKey is the key in which Patroni records the system identifier of
// the cluster's database once a node has created or adopted it.
func InitializeKey(cluster string) string { return PatroniNamespace + "/" + cluster + "/initialize" }

// LeaderRecordKey is synha's leader record (design D14). The agent's own
// copy of the key name is in internal/agent; the two must agree.
func LeaderRecordKey(cluster string) string { return "/synha/" + cluster + "/leader" }

// PatroniLeaderKey is Patroni's leader lock.
func PatroniLeaderKey(cluster string) string { return PatroniNamespace + "/" + cluster + "/leader" }

// ValidSysID mirrors Patroni's Ha.sysid_valid.
func ValidSysID(s string) bool {
	if len(s) < 10 {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// --- parameters carried over from a running primary ------------------------------

// FileAdopted holds the parameters `synha auto bootstrap adopt` read from
// the primary it designated. Only that node has it.
const FileAdopted = "adopted-parameters.yaml"

// CarriedParameters are the Patroni command-line options that adoption
// carries over from the running primary. Patroni would otherwise replace them
// with its own defaults (max_connections 100, and so on), because it passes
// them on the command line, where they win over postgresql.conf. They are
// also the settings a hot standby must have at least as high as its primary
// (max_connections, max_worker_processes, max_wal_senders,
// max_prepared_transactions, max_locks_per_transaction), so the value that
// runs today is the safe one. wal_keep_size is not carried: manual mode keeps
// WAL with a slot and runs with Postgres's 0, and automatic mode renders its
// own default, DefaultWALKeepSize (1GB), which a rewound node needs.
var CarriedParameters = []string{
	"max_connections", "max_worker_processes", "max_wal_senders", "max_replication_slots",
	"max_prepared_transactions", "max_locks_per_transaction", "track_commit_timestamp", "wal_level",
}

// Adopted is the content of FileAdopted.
type Adopted struct {
	// Node, SysID and Read say where and when the values were read.
	Node       string            `yaml:"node"`
	SysID      string            `yaml:"sysid"`
	Read       time.Time         `yaml:"read"`
	Parameters map[string]string `yaml:"parameters"`
}

// LoadAdopted reads FileAdopted from dir. A missing file is an empty Adopted.
func LoadAdopted(dir string) (Adopted, error) {
	var a Adopted
	b, err := os.ReadFile(Path(dir, FileAdopted))
	if errors.Is(err, os.ErrNotExist) {
		return a, nil
	}
	if err != nil {
		return a, err
	}
	if err := yaml.Unmarshal(b, &a); err != nil {
		return a, fmt.Errorf("parse %s: %w", Path(dir, FileAdopted), err)
	}
	return a, nil
}

// SaveAdopted writes FileAdopted into dir.
func SaveAdopted(dir string, a Adopted) error {
	b, err := yaml.Marshal(a)
	if err != nil {
		return err
	}
	head := "# Postgres settings `synha auto bootstrap adopt` read from the running primary, rendered into\n" +
		"# patroni.yml so Patroni does not replace them with its defaults. Generated; re-run the command\n" +
		"# instead of editing. auto.patroni.parameters in config.yaml wins over these.\n"
	return WriteFile(Path(dir, FileAdopted), append([]byte(head), b...), 0o644)
}

// Carry compares the running values of CarriedParameters with what
// patroni.yml renders without them and returns the values to carry: every
// running value that differs from Patroni's default or from synha's own
// setting, unless auto.patroni.parameters sets the parameter explicitly.
// overridden lists the explicit settings that differ from the running value.
func Carry(cfg config.Config, running map[string]string) (carry map[string]string, overridden []string) {
	carry = map[string]string{}
	for _, name := range CarriedParameters {
		v, ok := running[name]
		if !ok {
			continue
		}
		if explicit, set := cfg.Auto.Patroni.Parameters[name]; set {
			if explicit != v {
				overridden = append(overridden, fmt.Sprintf("%s: running %s, auto.patroni.parameters sets %s", name, v, explicit))
			}
			continue
		}
		if def, known := patroniDefaults[name]; known && def == v {
			continue
		}
		carry[name] = v
	}
	slices.Sort(overridden)
	return carry, overridden
}

// patroniDefaults are the values patroni.yml leads to when a carried
// parameter is not set: synha's own (wal_level, max_wal_senders,
// max_replication_slots) or Patroni 4.1.5's CMDLINE_OPTIONS defaults, as
// Postgres shows them.
var patroniDefaults = map[string]string{
	"max_connections":           "100",
	"max_worker_processes":      "8",
	"max_wal_senders":           "10",
	"max_replication_slots":     "10",
	"max_prepared_transactions": "0",
	"max_locks_per_transaction": "64",
	"track_commit_timestamp":    "off",
	"wal_level":                 "replica",
}
