package auto

import (
	"errors"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// FileEtcdState records how this member's etcd is to start, in auto.dir.
// EtcdEnv renders etcd.env from it and the configuration.
const FileEtcdState = "etcd-state.yaml"

// etcd's --initial-cluster-state values.
const (
	EtcdStateNew      = "new"
	EtcdStateExisting = "existing"
)

// EtcdState is the content of FileEtcdState.
type EtcdState struct {
	// Token is etcd's --initial-cluster-token. `synha auto init` mints one
	// per cluster (the cluster name and a random suffix) and every member
	// receives it with its bundle, so that two separate inits can never
	// produce the same etcd cluster and member IDs.
	Token string `yaml:"initial_cluster_token"`
	// ClusterState is new until this member has been seen in a running
	// cluster; then the agent seals the state (SealEtcdState): existing, with
	// an initial cluster of this member alone, so that a member whose data
	// directory was lost refuses to start instead of bootstrapping or
	// rejoining by itself.
	ClusterState string `yaml:"initial_cluster_state"`
	// InitialCluster, when set, replaces the --initial-cluster that the
	// configuration gives: the member alone once sealed, or the cluster's
	// current member list, which `synha auto member rejoin` writes for the
	// one start after a replace.
	InitialCluster string `yaml:"initial_cluster,omitempty"`
	// DataDir is etcd's data directory inside its container. Empty means
	// EtcdDataDir. `synha auto member rejoin` moves it to a fresh
	// subdirectory of the volume, which leaves the old data in place.
	DataDir string `yaml:"data_dir,omitempty"`
	// ClusterID and Bootstrapped record the first time the agent saw this
	// member in a cluster with quorum.
	ClusterID    string    `yaml:"cluster_id,omitempty"`
	Bootstrapped time.Time `yaml:"bootstrapped,omitempty"`
	// Generation counts `member rejoin` runs.
	Generation int `yaml:"generation,omitempty"`
}

// LoadEtcdState reads FileEtcdState. A missing file is a member that has not
// bootstrapped, with the cluster name as token (the layout before the file
// existed).
func LoadEtcdState(dir string) (EtcdState, error) {
	st := EtcdState{ClusterState: EtcdStateNew}
	b, err := os.ReadFile(Path(dir, FileEtcdState))
	if errors.Is(err, os.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	if err := yaml.Unmarshal(b, &st); err != nil {
		return st, fmt.Errorf("parse %s: %w", Path(dir, FileEtcdState), err)
	}
	switch st.ClusterState {
	case "":
		st.ClusterState = EtcdStateNew
	case EtcdStateNew, EtcdStateExisting:
	default:
		return st, fmt.Errorf("%s: initial_cluster_state %q must be new or existing", Path(dir, FileEtcdState), st.ClusterState)
	}
	return st, nil
}

// SaveEtcdState writes FileEtcdState.
func SaveEtcdState(dir string, st EtcdState) error {
	b, err := yaml.Marshal(st)
	if err != nil {
		return err
	}
	head := "# How this member's etcd starts, written by synha. etcd.env is rendered from it.\n"
	return WriteFile(Path(dir, FileEtcdState), append([]byte(head), b...), 0o644)
}

// SelfInitialCluster is an --initial-cluster that names this member alone.
func SelfInitialCluster(cfg config.Config) string {
	self, _ := cfg.Self()
	return self.NodeID + "=" + EtcdPeerURL(cfg, self)
}

// SealEtcdState is the state of a member that has bootstrapped: initial
// cluster state existing, with an initial cluster of this member alone. etcd
// reads the initial-* settings only when its data directory is empty, so a
// member with its data starts as before. A member whose data is lost finds
// no peer in that list to fetch the cluster from and refuses to start, which
// is what has to happen. With the full member list and existing it would
// rejoin the running cluster under its old member ID with an empty log, which
// breaks raft's promise that an acknowledged entry is on a majority; with new
// and two members wiped while the third is down, the two would bootstrap a
// fresh, empty cluster with the same IDs (review finding P2). `synha auto
// member rejoin` writes the full list for the one start after a replace.
func SealEtcdState(cfg config.Config, st EtcdState) EtcdState {
	st.ClusterState, st.InitialCluster = EtcdStateExisting, SelfInitialCluster(cfg)
	return st
}

// EtcdStateSealed reports whether st is what SealEtcdState gives.
func EtcdStateSealed(cfg config.Config, st EtcdState) bool {
	return st.ClusterState == EtcdStateExisting && st.InitialCluster == SelfInitialCluster(cfg)
}

// NewEtcdToken returns a fresh initial-cluster token for cluster.
func NewEtcdToken(cluster string) (string, error) {
	s, err := randomHex(6)
	if err != nil {
		return "", fmt.Errorf("generate etcd cluster token: %w", err)
	}
	return cluster + "-" + s, nil
}
