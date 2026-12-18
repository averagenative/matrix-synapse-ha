// Package config loads and validates the per-node configuration file.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// SchemaVersion is the configuration format this build reads and writes.
const SchemaVersion = 1

// Default ports used to derive advertise addresses from Config.PrivateAddress.
// They match the reference Compose stack.
const (
	DefaultPeerPort     = "7480"
	DefaultPostgresPort = "5432"
	DefaultSyncPort     = "2222"
)

// Values for Runtime.Engine.
const (
	EngineAuto   = "auto"
	EngineDocker = "docker"
	EnginePodman = "podman"
)

// Values for Fencing.OnUnconfirmedStart.
const (
	UnconfirmedStayDown = "stay-down"
	UnconfirmedStart    = "start"
)

// Values for Traffic.Backend.
const (
	TrafficProxy = "proxy"
)

// Config is the configuration of one node.
type Config struct {
	Version int `yaml:"version"`

	// NodeID names this node. It must be unique in the cluster.
	NodeID string `yaml:"node_id"`
	// StateDir holds the durable node state.
	StateDir string `yaml:"state_dir"`
	// ClusterTokenFile holds the shared secret that authenticates agents to
	// each other.
	ClusterTokenFile string `yaml:"cluster_token_file"`
	// PrivateAddress is this node's address on the private link, as a host
	// or IP without a port. When set, every advertise address that is not
	// set explicitly is derived from it: listen.advertise with the port of
	// listen.peer (default 7480), postgres.advertise_address with port 5432,
	// and sync.advertise_address with port 2222. An explicit setting always
	// wins. Empty derives nothing.
	PrivateAddress string `yaml:"private_address"`

	Listen      Listen      `yaml:"listen"`
	Peer        Peer        `yaml:"peer"`
	Runtime     Runtime     `yaml:"runtime"`
	Synapse     Synapse     `yaml:"synapse"`
	Postgres    Postgres    `yaml:"postgres"`
	Replication Replication `yaml:"replication"`
	Sync        Sync        `yaml:"sync"`
	Fencing     Fencing     `yaml:"fencing"`
	Traffic     Traffic     `yaml:"traffic"`

	// Mode selects the control loop: manual (the default), auto or
	// witness. See auto.go.
	Mode string `yaml:"mode"`
	Auto Auto   `yaml:"auto"`
}

// Listen configures the agent's own endpoints.
type Listen struct {
	// Peer is the host:port of the inter-agent API. It must be an address on
	// the private link, never a public one.
	Peer string `yaml:"peer"`
	// Control is the Unix socket the CLI uses to reach the local agent.
	Control string `yaml:"control"`
	// Advertise is the host:port at which the peer reaches this node's
	// inter-agent API. Set it when Peer binds every interface (0.0.0.0, as
	// in a container, where the private address does not exist). Empty
	// means Peer.
	Advertise string `yaml:"advertise"`
}

// Peer describes the other data node.
type Peer struct {
	// Address is the host:port of the peer's inter-agent API. It is empty on
	// the first node until a standby joins.
	Address string `yaml:"address"`
	// Timeout bounds each request to the peer.
	Timeout time.Duration `yaml:"timeout"`
	// OperationTimeout bounds a request that makes the peer do work, such
	// as stopping Synapse and Postgres or promoting its database.
	OperationTimeout time.Duration `yaml:"operation_timeout"`
}

// Runtime selects the container engine.
type Runtime struct {
	// Engine is "auto", "docker" or "podman".
	Engine string `yaml:"engine"`
	// Socket overrides the engine API socket path.
	Socket string `yaml:"socket"`
}

// ContainerRef identifies a managed container by name or by a label.
// Exactly one of the two must be set.
type ContainerRef struct {
	Container string `yaml:"container"`
	// Label is "key=value".
	Label string `yaml:"label"`
}

// Synapse configures supervision of the Synapse container.
type Synapse struct {
	ContainerRef `yaml:",inline"`
	// HealthURL is Synapse's health endpoint as reachable from the agent.
	HealthURL string `yaml:"health_url"`
	// StopTimeout is how long a graceful stop may take before the container
	// is killed.
	StopTimeout    time.Duration `yaml:"stop_timeout"`
	HealthInterval time.Duration `yaml:"health_interval"`
	// HealthFailures is the number of consecutive failed health checks after
	// which Synapse is restarted in place.
	HealthFailures int `yaml:"health_failures"`
	// StartupGrace is how long Synapse may take to become healthy after a
	// start before failures count.
	StartupGrace time.Duration `yaml:"startup_grace"`
	// StartTokenDir is the directory where the agent writes Synapse's start
	// token (design D33), as the agent sees it. The Synapse container mounts
	// the same directory, read-only, at the same path, and its entrypoint
	// (deploy/compose/synapse-start.sh) starts Synapse only with a valid
	// token.
	StartTokenDir string `yaml:"start_token_dir"`
	// LeaseDir is the directory where the agent writes Synapse's serving
	// lease in automatic mode (design D39), as the agent sees it. The
	// Synapse container mounts the same directory, read-only, at the same
	// path, and its start gate stops Synapse when the lease in the file
	// lease ends. A tmpfs: see deploy/compose/auto/compose.yaml.
	LeaseDir string `yaml:"lease_dir"`
}

// Postgres configures access to the local Postgres container.
type Postgres struct {
	ContainerRef `yaml:",inline"`
	// DataDir is the data directory inside the container.
	DataDir string `yaml:"data_dir"`
	// Database is the Synapse database name.
	Database string `yaml:"database"`
	// Superuser is the role the agent uses for administration, through
	// local socket access inside the container.
	Superuser string `yaml:"superuser"`
	// ReplicationUser is the role the standby streams as.
	ReplicationUser string `yaml:"replication_user"`
	// ReplicationPasswordFile holds the replication role's password.
	ReplicationPasswordFile string `yaml:"replication_password_file"`
	// AdvertiseAddress is the host:port at which the peer reaches this
	// node's Postgres over the private link.
	AdvertiseAddress string `yaml:"advertise_address"`
}

// Replication configures streaming replication.
type Replication struct {
	// Synchronous makes commits wait for the standby.
	Synchronous bool `yaml:"synchronous"`
	// MaxSlotWALKeepSize caps WAL retained for an offline standby, in
	// Postgres size syntax such as "8GB".
	MaxSlotWALKeepSize string `yaml:"max_slot_wal_keep_size"`
	// SwitchoverMaxLagBytes is the most lag a planned switchover tolerates
	// at preflight.
	SwitchoverMaxLagBytes int64 `yaml:"switchover_max_lag_bytes"`
}

// Sync configures file replication from leader to standby.
type Sync struct {
	Interval time.Duration `yaml:"interval"`
	// ConfigPaths are files and directories synced first in every cycle:
	// signing key, homeserver.yaml, log config, appservice registrations.
	ConfigPaths []string `yaml:"config_paths"`
	// MediaPath is the media store directory.
	MediaPath string `yaml:"media_path"`
	// MaxDelete aborts a cycle that would delete more than this many files.
	MaxDelete int `yaml:"max_delete"`
	// Target is the peer's sync endpoint as host:port.
	Target string `yaml:"target"`
	// KeyFile is the private key used for sync.
	KeyFile string `yaml:"key_file"`
	// WarnAfter raises a warning when no cycle has succeeded for this long.
	WarnAfter time.Duration `yaml:"warn_after"`
	// Root is the sync root: every synced path is inside it, and the peer's
	// sidecar mounts the same volume at the same path.
	Root string `yaml:"root"`
	// AdvertiseAddress is where the peer reaches this node's sync sidecar,
	// host:port. Empty means the host of this node's API address and port
	// 2222.
	AdvertiseAddress string `yaml:"advertise_address"`
	// HostKeyFile is this node's sidecar public host key as the agent sees
	// it; it is given to the peer at join so the peer can pin it.
	HostKeyFile string `yaml:"host_key_file"`
	// AuthorizedKeysFile is where the agent writes the restricted key line
	// that the sidecar mounts. Empty means sync_authorized_keys in the
	// state directory.
	AuthorizedKeysFile string `yaml:"authorized_keys_file"`
	// KnownHostsFile pins the peer sidecar's host key. Empty means
	// sync_known_hosts in the state directory.
	KnownHostsFile string `yaml:"known_hosts_file"`
	// RescueWindow is how long a node that served keeps what the other
	// node's pushes delete or replace on it, once it takes pushes again
	// (D42): such files go to .synha-rescue under the sync root instead of
	// being removed. Zero turns rescue off.
	RescueWindow time.Duration `yaml:"rescue_window"`
	// RescueKeep is how long a kept file stays before the agent removes it.
	RescueKeep time.Duration `yaml:"rescue_keep"`
	// RescueMax ends a rescue window early once the rescue directory holds
	// this much.
	RescueMax ByteSize `yaml:"rescue_max"`
}

// ByteSize is a size in bytes. In YAML it is a whole number of bytes, or a
// whole number followed by KiB, MiB, GiB or TiB.
type ByteSize int64

// UnmarshalYAML reads a ByteSize.
func (b *ByteSize) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: a size must be a number of bytes or a number with KiB, MiB, GiB or TiB", n.Line)
	}
	v, err := ParseByteSize(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	*b = v
	return nil
}

// MarshalYAML writes b as UnmarshalYAML reads it, with the largest unit that
// divides it.
func (b ByteSize) MarshalYAML() (any, error) { return b.String(), nil }

// ParseByteSize parses "123", "512MiB", "2GiB" and the like.
func ParseByteSize(s string) (ByteSize, error) {
	units := []struct {
		suffix string
		shift  uint
	}{{"KiB", 10}, {"MiB", 20}, {"GiB", 30}, {"TiB", 40}}
	num, shift := strings.TrimSpace(s), uint(0)
	for _, u := range units {
		if v, ok := strings.CutSuffix(num, u.suffix); ok {
			num, shift = strings.TrimSpace(v), u.shift
			break
		}
	}
	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64>>shift {
		return 0, fmt.Errorf("size %q must be a whole number of bytes, or one followed by KiB, MiB, GiB or TiB", s)
	}
	return ByteSize(n << shift), nil
}

// Human formats b for people: one decimal in the largest unit it reaches.
func (b ByteSize) Human() string {
	for _, u := range []struct {
		suffix string
		shift  uint
	}{{"TiB", 40}, {"GiB", 30}, {"MiB", 20}, {"KiB", 10}} {
		if b >= 1<<u.shift {
			return strconv.FormatFloat(float64(b)/float64(int64(1)<<u.shift), 'f', 1, 64) + " " + u.suffix
		}
	}
	return strconv.FormatInt(int64(b), 10) + " bytes"
}

// String formats b with the largest unit that divides it.
func (b ByteSize) String() string {
	for _, u := range []struct {
		suffix string
		shift  uint
	}{{"TiB", 40}, {"GiB", 30}, {"MiB", 20}, {"KiB", 10}} {
		if b != 0 && b%(1<<u.shift) == 0 {
			return strconv.FormatInt(int64(b>>u.shift), 10) + u.suffix
		}
	}
	return strconv.FormatInt(int64(b), 10)
}

// Fencing configures the single-writer safety checks.
type Fencing struct {
	// OnUnconfirmedStart is what a node that believes it is leader does at
	// start when nothing can confirm it: "stay-down" or "start".
	OnUnconfirmedStart string `yaml:"on_unconfirmed_start"`
	// PollInterval is how often a running leader checks for a higher epoch.
	PollInterval time.Duration `yaml:"poll_interval"`
}

// Traffic selects and configures the traffic backend.
type Traffic struct {
	Backend string       `yaml:"backend"`
	Proxy   ProxyTraffic `yaml:"proxy"`
}

// ProxyTraffic configures the proxy backend.
type ProxyTraffic struct {
	// Listen is the host:port of the unauthenticated leader endpoint that a
	// reverse proxy health-checks.
	Listen string `yaml:"listen"`
}

// Default returns a configuration with every default applied and the
// node-specific fields empty.
func Default() Config {
	return Config{
		Version:          SchemaVersion,
		Mode:             ModeManual,
		Auto:             defaultAuto(),
		StateDir:         "/var/lib/synha",
		ClusterTokenFile: "/etc/synha/cluster-token",
		Listen: Listen{
			Control: "/run/synha/control.sock",
		},
		Peer:    Peer{Timeout: 5 * time.Second, OperationTimeout: 5 * time.Minute},
		Runtime: Runtime{Engine: EngineAuto},
		Synapse: Synapse{
			ContainerRef:   ContainerRef{Container: "synapse"},
			HealthURL:      "http://synapse:8008/health",
			StopTimeout:    30 * time.Second,
			HealthInterval: 10 * time.Second,
			HealthFailures: 3,
			StartupGrace:   2 * time.Minute,
			StartTokenDir:  "/synha-start",
			LeaseDir:       "/synha-lease",
		},
		Postgres: Postgres{
			ContainerRef:            ContainerRef{Container: "synapse-postgres"},
			DataDir:                 "/var/lib/postgresql/data",
			Database:                "synapse",
			Superuser:               "postgres",
			ReplicationUser:         "synha_repl",
			ReplicationPasswordFile: "/etc/synha/replication-password",
		},
		Replication: Replication{
			MaxSlotWALKeepSize:    "8GB",
			SwitchoverMaxLagBytes: 16 << 20,
		},
		Sync: Sync{
			Interval:     30 * time.Second,
			MaxDelete:    1000,
			KeyFile:      "/etc/synha/sync_ed25519",
			WarnAfter:    10 * time.Minute,
			Root:         "/data",
			RescueWindow: 24 * time.Hour,
			RescueKeep:   14 * 24 * time.Hour,
			RescueMax:    2 << 30,
		},
		Fencing: Fencing{
			OnUnconfirmedStart: UnconfirmedStayDown,
			PollInterval:       5 * time.Second,
		},
		Traffic: Traffic{
			Backend: TrafficProxy,
			Proxy:   ProxyTraffic{Listen: ":7481"},
		},
	}
}

// Load reads, defaults and validates the configuration at path.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- operator-supplied config path
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	cfg, err := Parse(data)
	if err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// Parse decodes configuration from YAML over the defaults and validates it.
// Unknown keys are an error so that typos do not silently fall back to a
// default.
func Parse(data []byte) (Config, error) {
	cfg := Default()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}
	cfg.deriveAdvertise()
	// A container given by label replaces the default container name.
	normaliseRef(&cfg.Synapse.ContainerRef, data, "synapse")
	normaliseRef(&cfg.Postgres.ContainerRef, data, "postgres")
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// deriveAdvertise fills the advertise addresses that were left empty from
// PrivateAddress. It does nothing when PrivateAddress is empty or not a valid
// host, so that Validate reports the real problem.
func (c *Config) deriveAdvertise() {
	if c.PrivateAddress == "" || checkPrivateAddress(c.PrivateAddress) != nil {
		return
	}
	if c.Listen.Advertise == "" {
		port := DefaultPeerPort
		if _, p, err := net.SplitHostPort(c.Listen.Peer); err == nil && p != "" {
			port = p
		}
		c.Listen.Advertise = net.JoinHostPort(c.PrivateAddress, port)
	}
	if c.Postgres.AdvertiseAddress == "" {
		c.Postgres.AdvertiseAddress = net.JoinHostPort(c.PrivateAddress, DefaultPostgresPort)
	}
	if c.Sync.AdvertiseAddress == "" {
		c.Sync.AdvertiseAddress = net.JoinHostPort(c.PrivateAddress, DefaultSyncPort)
	}
}

// checkPrivateAddress accepts a host name or IP address without a port that
// another machine can connect to.
func checkPrivateAddress(addr string) error {
	switch {
	case strings.TrimSpace(addr) != addr || strings.ContainsAny(addr, " \t/[]"):
		return fmt.Errorf("%q must be a bare host name or IP address", addr)
	case net.ParseIP(addr) == nil && strings.Contains(addr, ":"):
		return fmt.Errorf("%q has a port; give only the address, such as 100.64.0.1", addr)
	}
	if ip := net.ParseIP(addr); ip != nil && ip.IsUnspecified() {
		return fmt.Errorf("%q is a wildcard; give the address the peer connects to", addr)
	}
	return nil
}

// normaliseRef clears a defaulted container name when the file set only a
// label for that section.
func normaliseRef(ref *ContainerRef, data []byte, section string) {
	if ref.Label == "" {
		return
	}
	var raw map[string]any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return
	}
	sec, _ := raw[section].(map[string]any)
	if _, ok := sec["container"]; !ok {
		ref.Container = ""
	}
}

// Marshal encodes the configuration as YAML.
func (c Config) Marshal() ([]byte, error) {
	return yaml.Marshal(c)
}

// Validate reports every problem found, joined into one error.
func (c Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if c.Version > SchemaVersion {
		add("version %d is newer than this build supports (%d); upgrade synha", c.Version, SchemaVersion)
	}
	if c.Version < 1 {
		add("version must be at least 1")
	}
	if strings.TrimSpace(c.NodeID) == "" {
		add("node_id is required")
	} else if strings.ContainsAny(c.NodeID, " \t\n/=;") {
		add("node_id %q must not contain whitespace or any of / = ;", c.NodeID)
	}
	if c.StateDir == "" {
		add("state_dir is required")
	}
	c.validateAuto(add)
	if c.ClusterTokenFile == "" {
		add("cluster_token_file is required")
	}

	if c.PrivateAddress != "" {
		if err := checkPrivateAddress(c.PrivateAddress); err != nil {
			add("private_address: %w", err)
		}
	}
	if err := checkHostPort(c.Listen.Peer); err != nil {
		add("listen.peer: %w", err)
	}
	if c.Listen.Control == "" {
		add("listen.control is required")
	}
	if c.Peer.Address != "" {
		if err := checkHostPort(c.Peer.Address); err != nil {
			add("peer.address: %w", err)
		}
	}
	if c.Peer.Timeout <= 0 {
		add("peer.timeout must be positive")
	}
	if c.Peer.OperationTimeout <= 0 {
		add("peer.operation_timeout must be positive")
	}
	if c.Listen.Advertise != "" {
		if err := checkAdvertised(c.Listen.Advertise); err != nil {
			add("listen.advertise: %w", err)
		}
	}

	switch c.Runtime.Engine {
	case EngineAuto, EngineDocker, EnginePodman:
	default:
		add("runtime.engine %q must be one of auto, docker, podman", c.Runtime.Engine)
	}

	if err := c.Synapse.validate(); err != nil {
		add("synapse: %w", err)
	}
	if c.Synapse.HealthURL == "" {
		add("synapse.health_url is required")
	}
	if c.Synapse.StopTimeout <= 0 {
		add("synapse.stop_timeout must be positive")
	}
	if c.Synapse.HealthInterval <= 0 {
		add("synapse.health_interval must be positive")
	}
	if c.Synapse.HealthFailures < 1 {
		add("synapse.health_failures must be at least 1")
	}
	if c.Synapse.StartupGrace < 0 {
		add("synapse.startup_grace must not be negative")
	}

	if err := c.Postgres.validate(); err != nil {
		add("postgres: %w", err)
	}
	for name, v := range map[string]string{
		"postgres.data_dir":                  c.Postgres.DataDir,
		"postgres.database":                  c.Postgres.Database,
		"postgres.superuser":                 c.Postgres.Superuser,
		"postgres.replication_user":          c.Postgres.ReplicationUser,
		"postgres.replication_password_file": c.Postgres.ReplicationPasswordFile,
	} {
		if v == "" {
			add("%s is required", name)
		}
	}
	if c.Postgres.AdvertiseAddress == "" {
		add("postgres.advertise_address is required (or set private_address)")
	} else if err := checkHostPort(c.Postgres.AdvertiseAddress); err != nil {
		add("postgres.advertise_address: %w", err)
	}

	if c.Replication.MaxSlotWALKeepSize == "" {
		add("replication.max_slot_wal_keep_size is required")
	}
	if c.Replication.SwitchoverMaxLagBytes < 0 {
		add("replication.switchover_max_lag_bytes must not be negative")
	}

	if c.Sync.Interval <= 0 {
		add("sync.interval must be positive")
	}
	if c.Sync.MaxDelete < 0 {
		add("sync.max_delete must not be negative")
	}
	if c.Sync.Target != "" {
		if err := checkHostPort(c.Sync.Target); err != nil {
			add("sync.target: %w", err)
		}
	}
	if c.Sync.AdvertiseAddress != "" {
		if err := checkAdvertised(c.Sync.AdvertiseAddress); err != nil {
			add("sync.advertise_address: %w", err)
		}
	}
	if !strings.HasPrefix(c.Sync.Root, "/") {
		add("sync.root %q must be an absolute path", c.Sync.Root)
	}
	if c.Sync.RescueWindow < 0 {
		add("sync.rescue_window must not be negative (0 turns rescue off)")
	}
	if c.Sync.RescueWindow > 0 {
		if c.Sync.RescueKeep <= 0 {
			add("sync.rescue_keep must be positive while sync.rescue_window is set")
		}
		if c.Sync.RescueMax <= 0 {
			add("sync.rescue_max must be positive while sync.rescue_window is set")
		}
	}

	switch c.Fencing.OnUnconfirmedStart {
	case UnconfirmedStayDown, UnconfirmedStart:
	default:
		add("fencing.on_unconfirmed_start %q must be stay-down or start", c.Fencing.OnUnconfirmedStart)
	}
	if c.Fencing.PollInterval <= 0 {
		add("fencing.poll_interval must be positive")
	}

	switch c.Traffic.Backend {
	case TrafficProxy:
		if err := checkHostPort(c.Traffic.Proxy.Listen); err != nil {
			add("traffic.proxy.listen: %w", err)
		}
	default:
		add("traffic.backend %q is not supported (supported: proxy)", c.Traffic.Backend)
	}

	return errors.Join(errs...)
}

func (r ContainerRef) validate() error {
	switch {
	case r.Container == "" && r.Label == "":
		return errors.New("one of container or label is required")
	case r.Container != "" && r.Label != "":
		return errors.New("set container or label, not both")
	case r.Label != "" && !strings.Contains(r.Label, "="):
		return fmt.Errorf("label %q must have the form key=value", r.Label)
	}
	return nil
}

// checkAdvertised accepts "host:port" where host is an address another
// machine can connect to: not empty and not a wildcard such as 0.0.0.0.
func checkAdvertised(addr string) error {
	if err := checkHostPort(addr); err != nil {
		return err
	}
	if IsWildcardHost(addr) {
		return fmt.Errorf("%q has no specific host; give the address the peer connects to", addr)
	}
	return nil
}

// IsWildcardHost reports whether the host of addr ("host:port") is empty or
// an unspecified address such as 0.0.0.0 or ::, which can be listened on but
// not connected to.
func IsWildcardHost(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return host == "" || (ip != nil && ip.IsUnspecified())
}

// checkHostPort accepts "host:port" and ":port".
func checkHostPort(addr string) error {
	if addr == "" {
		return errors.New("is required")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%q is not host:port", addr)
	}
	if port == "" {
		return fmt.Errorf("%q has no port", addr)
	}
	return nil
}
