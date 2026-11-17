package patroni

import (
	"errors"
	"fmt"
	"net"
	"path"
	"regexp"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Defaults applied by Validate and Render when a timing field is zero.
const (
	DefaultTTL                  = 30
	DefaultLoopWait             = 10
	DefaultRetryTimeout         = 10
	DefaultMaximumLagOnFailover = int64(1048576)
)

// Config is what synha needs to render a patroni.yml for one node.
type Config struct {
	Scope string // cluster name
	Name  string // this member's name; must be unique and stable

	DataDir string // Postgres data directory inside the container

	RESTListen                 string // e.g. "0.0.0.0:8008"
	RESTConnect                string // how other members reach this node's REST API, e.g. "100.64.0.1:8009"
	RESTUsername, RESTPassword string // protect the unsafe endpoints

	PGListen  string // e.g. "0.0.0.0:5432"
	PGConnect string // how other members reach this node's Postgres, e.g. "100.64.0.1:5432"

	EtcdHosts                             []string // "host:port" of every etcd member
	EtcdCAFile, EtcdCertFile, EtcdKeyFile string   // paths inside the Patroni container; all three or none (none means plain HTTP)

	Superuser           string // existing Postgres superuser role; Patroni connects through the local unix socket, no password
	ReplicationUser     string
	ReplicationPassword string
	RewindUser          string
	RewindPassword      string

	// ExtraHBA lines are appended to the generated pg_hba.conf, for example the line that lets
	// Synapse connect. Patroni rewrites pg_hba.conf from this file on every start, so anything
	// the existing pg_hba.conf allowed must be listed here.
	ExtraHBA []string

	TTL, LoopWait, RetryTimeout int   // seconds; dynamic configuration, used when this node bootstraps the DCS; 0 means the Patroni default
	MaximumLagOnFailover        int64 // bytes; 0 means 1 MiB
	SynchronousMode             bool

	Watchdog bool // configure the watchdog section (mode: automatic, /dev/watchdog) when true, mode off when false
}

var (
	reName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)
	reRole = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$.-]*$`)
)

func (c Config) withDefaults() Config {
	if c.TTL == 0 {
		c.TTL = DefaultTTL
	}
	if c.LoopWait == 0 {
		c.LoopWait = DefaultLoopWait
	}
	if c.RetryTimeout == 0 {
		c.RetryTimeout = DefaultRetryTimeout
	}
	if c.MaximumLagOnFailover == 0 {
		c.MaximumLagOnFailover = DefaultMaximumLagOnFailover
	}
	return c
}

func (c Config) tls() bool {
	return c.EtcdCAFile != "" || c.EtcdCertFile != "" || c.EtcdKeyFile != ""
}

func checkAddr(field, v string) error {
	if v == "" {
		return fmt.Errorf("%s is required", field)
	}
	host, port, err := net.SplitHostPort(v)
	if err != nil {
		return fmt.Errorf("%s %q: %w", field, v, err)
	}
	if host == "" {
		return fmt.Errorf("%s %q: host is empty", field, v)
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("%s %q: bad port", field, v)
	}
	return nil
}

func checkSecret(field, v string) error {
	if v == "" {
		return fmt.Errorf("%s is required", field)
	}
	if strings.ContainsAny(v, "\r\n\x00") {
		return fmt.Errorf("%s must not contain a newline or NUL", field)
	}
	return nil
}

// Validate reports the first problem: missing fields, TTL too small for LoopWait and RetryTimeout
// (Patroni requires loop_wait + 2*retry_timeout <= ttl), bad addresses.
func (c Config) Validate() error {
	if c.Scope == "" {
		return errors.New("config: Scope is required")
	}
	if !reName.MatchString(c.Scope) {
		return fmt.Errorf("config: Scope %q: use letters, digits, '_', '.' and '-'", c.Scope)
	}
	if c.Name == "" {
		return errors.New("config: Name is required")
	}
	if !reName.MatchString(c.Name) {
		return fmt.Errorf("config: Name %q: use letters, digits, '_', '.' and '-'", c.Name)
	}
	if c.DataDir == "" {
		return errors.New("config: DataDir is required")
	}
	if !path.IsAbs(c.DataDir) {
		return fmt.Errorf("config: DataDir %q must be an absolute path", c.DataDir)
	}
	for _, a := range []struct{ f, v string }{
		{"RESTListen", c.RESTListen}, {"RESTConnect", c.RESTConnect},
		{"PGListen", c.PGListen}, {"PGConnect", c.PGConnect},
	} {
		if err := checkAddr(a.f, a.v); err != nil {
			return err
		}
	}
	if (c.RESTUsername == "") != (c.RESTPassword == "") {
		return errors.New("RESTUsername and RESTPassword must be set together")
	}
	if c.RESTPassword != "" {
		if err := checkSecret("RESTPassword", c.RESTPassword); err != nil {
			return err
		}
	}
	if c.RESTUsername != "" && strings.Contains(c.RESTUsername, ":") {
		return errors.New("RESTUsername must not contain ':'")
	}
	if len(c.EtcdHosts) == 0 {
		return errors.New("EtcdHosts is required")
	}
	for i, h := range c.EtcdHosts {
		if err := checkAddr(fmt.Sprintf("EtcdHosts[%d]", i), h); err != nil {
			return err
		}
	}
	if c.tls() && (c.EtcdCAFile == "" || c.EtcdCertFile == "" || c.EtcdKeyFile == "") {
		return errors.New("EtcdCAFile, EtcdCertFile and EtcdKeyFile must be set together (or all left empty for plain HTTP)")
	}
	for _, r := range []struct{ f, v string }{
		{"Superuser", c.Superuser}, {"ReplicationUser", c.ReplicationUser}, {"RewindUser", c.RewindUser},
	} {
		if r.v == "" {
			return fmt.Errorf("%s is required", r.f)
		}
		if !reRole.MatchString(r.v) {
			return fmt.Errorf("%s %q: use letters, digits, '_', '$', '.' and '-'", r.f, r.v)
		}
	}
	if err := checkSecret("ReplicationPassword", c.ReplicationPassword); err != nil {
		return err
	}
	if err := checkSecret("RewindPassword", c.RewindPassword); err != nil {
		return err
	}
	for i, l := range c.ExtraHBA {
		if strings.TrimSpace(l) == "" || strings.ContainsAny(l, "\r\n") {
			return fmt.Errorf("ExtraHBA[%d] must be one non-empty line", i)
		}
	}
	d := c.withDefaults()
	if d.LoopWait < 1 {
		return fmt.Errorf("LoopWait %d: minimum is 1", d.LoopWait)
	}
	if d.RetryTimeout < 3 {
		return fmt.Errorf("RetryTimeout %d: minimum is 3", d.RetryTimeout)
	}
	if d.TTL < 20 {
		return fmt.Errorf("TTL %d: minimum is 20", d.TTL)
	}
	if d.LoopWait+2*d.RetryTimeout > d.TTL {
		return fmt.Errorf("TTL %d is too small: Patroni requires loop_wait + 2*retry_timeout <= ttl (%d + 2*%d = %d)",
			d.TTL, d.LoopWait, d.RetryTimeout, d.LoopWait+2*d.RetryTimeout)
	}
	if d.MaximumLagOnFailover < 0 {
		return errors.New("MaximumLagOnFailover must not be negative")
	}
	return nil
}

// HBALines returns the pg_hba.conf lines Render emits, in order.
func (c Config) HBALines() []string {
	lines := []string{
		"local all all trust",
		fmt.Sprintf("host replication %s 0.0.0.0/0 scram-sha-256", c.ReplicationUser),
		fmt.Sprintf("host replication %s ::/0 scram-sha-256", c.ReplicationUser),
		fmt.Sprintf("host postgres %s 0.0.0.0/0 scram-sha-256", c.RewindUser),
		fmt.Sprintf("host postgres %s ::/0 scram-sha-256", c.RewindUser),
	}
	return append(lines, c.ExtraHBA...)
}

// Postgres parameters that streaming replication and pg_rewind need.
func pgParameters() *yaml.Node {
	return mapNode(
		"wal_level", str("replica"),
		"hot_standby", str("on"),
		"wal_log_hints", str("on"),
		"max_wal_senders", num(10),
		"max_replication_slots", num(10),
	)
}

// --- yaml.Node helpers: they keep key order and let yaml.v3 pick safe quoting ---

// str is a string scalar. Values are always double-quoted: Patroni reads the file with PyYAML,
// which follows YAML 1.1 and turns unquoted on/off/yes/no/y/n into booleans and "10:5432" into
// a number, whereas yaml.v3 (YAML 1.2) would leave them plain.
func str(s string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: s, Style: yaml.DoubleQuotedStyle}
}

// key is a mapping key, left plain.
func key(s string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: s}
}

func num(n int64) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: strconv.FormatInt(n, 10)}
}

func boolean(b bool) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!bool", Value: strconv.FormatBool(b)}
}

func seq(items ...*yaml.Node) *yaml.Node {
	return &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Content: items}
}

func strSeq(items []string) *yaml.Node {
	n := seq()
	for _, s := range items {
		n.Content = append(n.Content, str(s))
	}
	return n
}

func mapNode(kv ...any) *yaml.Node {
	n := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for i := 0; i+1 < len(kv); i += 2 {
		n.Content = append(n.Content, key(kv[i].(string)), kv[i+1].(*yaml.Node))
	}
	return n
}

const header = `# Patroni configuration generated by synha. DO NOT EDIT.
# This file contains passwords: it must be mode 0600 and owned by the postgres user
# (uid of the postgres user inside the Patroni container).
`

// Render returns the patroni.yml contents. It never includes a bootstrap.initdb that would
// initialise a NEW database in a way Synapse cannot use: when Patroni does have to initialise
// (empty data dir, no cluster in the DCS) it uses encoding UTF8 and locale C.
func Render(c Config) ([]byte, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	c = c.withDefaults()

	etcd := mapNode("hosts", strSeq(c.EtcdHosts))
	if c.tls() {
		etcd.Content = append(etcd.Content,
			key("protocol"), str("https"),
			key("cacert"), str(c.EtcdCAFile),
			key("cert"), str(c.EtcdCertFile),
			key("key"), str(c.EtcdKeyFile),
		)
	}

	rest := mapNode("listen", str(c.RESTListen), "connect_address", str(c.RESTConnect))
	if c.RESTUsername != "" {
		rest.Content = append(rest.Content, key("authentication"),
			mapNode("username", str(c.RESTUsername), "password", str(c.RESTPassword)))
	}

	watchdog := "off"
	if c.Watchdog {
		watchdog = "automatic"
	}

	dcs := mapNode(
		"ttl", num(int64(c.TTL)),
		"loop_wait", num(int64(c.LoopWait)),
		"retry_timeout", num(int64(c.RetryTimeout)),
		"maximum_lag_on_failover", num(c.MaximumLagOnFailover),
		"synchronous_mode", boolean(c.SynchronousMode),
		"postgresql", mapNode(
			"use_pg_rewind", boolean(true),
			"use_slots", boolean(true),
			"parameters", pgParameters(),
		),
	)

	root := mapNode(
		"scope", str(c.Scope),
		"name", str(c.Name),
		"etcd3", etcd,
		"restapi", rest,
		"bootstrap", mapNode(
			"dcs", dcs,
			// Only used when Patroni initialises a brand-new cluster (empty data directory and
			// nothing in the DCS). Synapse requires UTF8 encoding and the C collation.
			"initdb", seq(
				mapNode("encoding", str("UTF8")),
				mapNode("locale", str("C")),
				str("data-checksums"),
			),
		),
		"postgresql", mapNode(
			"data_dir", str(c.DataDir),
			"listen", str(c.PGListen),
			"connect_address", str(c.PGConnect),
			"use_unix_socket", boolean(true),
			"pgpass", str("/tmp/pgpass"),
			"use_pg_rewind", boolean(true),
			"use_slots", boolean(true),
			"authentication", mapNode(
				"superuser", mapNode("username", str(c.Superuser)),
				"replication", mapNode("username", str(c.ReplicationUser), "password", str(c.ReplicationPassword)),
				"rewind", mapNode("username", str(c.RewindUser), "password", str(c.RewindPassword)),
			),
			"parameters", pgParameters(),
			"pg_hba", strSeq(c.HBALines()),
		),
		"watchdog", mapNode("mode", str(watchdog), "device", str("/dev/watchdog")),
	)

	var sb strings.Builder
	enc := yaml.NewEncoder(&sb)
	enc.SetIndent(2)
	if err := enc.Encode(root); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return []byte(header + sb.String()), nil
}
