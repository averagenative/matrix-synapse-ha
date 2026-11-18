package auto

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// perNodeAutoKeys are the keys of the auto section that may differ between
// nodes. Every other key, including ones added later, is compared at
// enrolment: a setting that is not known to be per node is treated as
// cluster-wide, which fails closed.
var perNodeAutoKeys = []string{
	"dir",
	"patroni.url",
	"patroni.rest_port",
	"patroni.poll_interval",
	"patroni.watchdog",
	"fence_postgres",
}

// ClusterSettings returns the settings that must be equal on every node of
// the cluster, flattened to "auto.patroni.ttl" style keys with string
// values: the auto section without its per-node keys, the members as
// "auto.members.<node_id>" = "<address> <role>", and replication.synchronous
// and replication.max_slot_wal_keep_size.
func ClusterSettings(cfg config.Config) (map[string]string, error) {
	a := cfg.Auto
	members := a.Members
	a.Members = nil
	b, err := yaml.Marshal(a)
	if err != nil {
		return nil, err
	}
	var tree map[string]any
	if err := yaml.Unmarshal(b, &tree); err != nil {
		return nil, err
	}
	out := map[string]string{}
	flatten("auto", tree, out)
	for _, k := range perNodeAutoKeys {
		delete(out, "auto."+k)
	}
	delete(out, "auto.members")
	for _, m := range members {
		out["auto.members."+m.NodeID] = m.Address + " " + m.Role
	}
	out["replication.synchronous"] = strconv.FormatBool(cfg.Replication.Synchronous)
	out["replication.max_slot_wal_keep_size"] = cfg.Replication.MaxSlotWALKeepSize
	return out, nil
}

func flatten(prefix string, v any, out map[string]string) {
	switch t := v.(type) {
	case map[string]any:
		if len(t) == 0 {
			return
		}
		for k, c := range t {
			flatten(prefix+"."+k, c, out)
		}
	case nil:
	case []any:
		parts := make([]string, len(t))
		for i, c := range t {
			parts[i] = fmt.Sprint(c)
		}
		out[prefix] = "[" + strings.Join(parts, ", ") + "]"
	default:
		out[prefix] = fmt.Sprint(t)
	}
}

// DiffSettings compares the cluster settings of two nodes and describes
// every difference, sorted by key. Empty means they agree.
func DiffSettings(here, there map[string]string, hereName, thereName string) []string {
	keys := map[string]bool{}
	for k := range here {
		keys[k] = true
	}
	for k := range there {
		keys[k] = true
	}
	var out []string
	for k := range keys {
		a, aok := here[k]
		b, bok := there[k]
		switch {
		case aok && bok && a == b:
		case !aok:
			out = append(out, fmt.Sprintf("%s: not set on %s, %q on %s", k, hereName, b, thereName))
		case !bok:
			out = append(out, fmt.Sprintf("%s: %q on %s, not set on %s", k, a, hereName, thereName))
		default:
			out = append(out, fmt.Sprintf("%s: %q on %s, %q on %s", k, a, hereName, b, thereName))
		}
	}
	slices.Sort(out)
	return out
}
