package agent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// kvGateway is a tiny etcd JSON gateway: range of one key and the delete
// transaction ClearSpentDesignation sends.
type kvGateway struct {
	mu   sync.Mutex
	kv   map[string]string
	rev  map[string]int64
	txns []map[string]any
	// failCompare makes every transaction answer succeeded:false.
	failCompare bool
}

func (g *kvGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	b64d := func(s string) string { b, _ := base64.StdEncoding.DecodeString(s); return string(b) }
	switch r.URL.Path {
	case "/v3/kv/range":
		k := b64d(body["key"].(string))
		v, ok := g.kv[k]
		if !ok {
			_ = json.NewEncoder(w).Encode(map[string]any{"header": map[string]any{}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"kvs": []map[string]any{{
			"key": body["key"], "value": base64.StdEncoding.EncodeToString([]byte(v)), "mod_revision": strconv.FormatInt(g.rev[k], 10),
		}}})
	case "/v3/kv/txn":
		g.txns = append(g.txns, body)
		if g.failCompare {
			_ = json.NewEncoder(w).Encode(map[string]any{"header": map[string]any{}})
			return
		}
		for _, c := range body["compare"].([]any) {
			m := c.(map[string]any)
			k := b64d(m["key"].(string))
			if m["mod_revision"] != strconv.FormatInt(g.rev[k], 10) {
				_ = json.NewEncoder(w).Encode(map[string]any{"header": map[string]any{}})
				return
			}
		}
		for _, s := range body["success"].([]any) {
			if d, ok := s.(map[string]any)["request_delete_range"].(map[string]any); ok {
				k := b64d(d["key"].(string))
				delete(g.kv, k)
				delete(g.rev, k)
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"succeeded": true})
	default:
		http.NotFound(w, r)
	}
}

func spentSetup(t *testing.T, kv map[string]string, rev map[string]int64) (config.Config, *etcdgw.Client, *kvGateway) {
	t.Helper()
	g := &kvGateway{kv: kv, rev: rev}
	ts := httptest.NewServer(g)
	t.Cleanup(ts.Close)
	cfg := config.Default()
	cfg.Auto.Cluster = "spent"
	return cfg, etcdgw.New([]string{ts.URL}, nil, 2*time.Second), g
}

func TestClearSpentDesignation(t *testing.T) {
	initKey, desigKey := auto.InitializeKey("spent"), auto.BootstrapKey("spent")
	desig := string(auto.NewDesignation("home", auto.DesignateNew, "", "home", time.Now(), time.Hour).Marshal())
	const sysid = "7000000000000000003"

	t.Run("deletes once the cluster exists", func(t *testing.T) {
		cfg, cl, g := spentSetup(t, map[string]string{initKey: sysid, desigKey: desig},
			map[string]int64{initKey: 11, desigKey: 14})
		removed, err := ClearSpentDesignation(context.Background(), cfg, cl)
		if err != nil || !removed {
			t.Fatalf("removed = %v err = %v", removed, err)
		}
		if _, still := g.kv[desigKey]; still {
			t.Error("the designation is still there")
		}
		if g.kv[initKey] != sysid {
			t.Error("the initialize key must stay")
		}
		if len(g.txns) != 1 {
			t.Fatalf("txns = %d, want one", len(g.txns))
		}
		revs := map[string]string{}
		for _, c := range g.txns[0]["compare"].([]any) {
			m := c.(map[string]any)
			k, _ := base64.StdEncoding.DecodeString(m["key"].(string))
			if m["target"] != "MOD" || m["result"] != "EQUAL" {
				t.Errorf("compare = %v", m)
			}
			revs[string(k)] = m["mod_revision"].(string)
		}
		if len(revs) != 2 || revs[initKey] != "11" || revs[desigKey] != "14" {
			t.Errorf("compares = %v, want both revisions", revs)
		}
	})

	for _, tt := range []struct {
		name string
		kv   map[string]string
	}{
		{"initialize absent", map[string]string{desigKey: desig}},
		{"initialize empty", map[string]string{initKey: "", desigKey: desig}},
		{"initialize not a system identifier", map[string]string{initKey: "creating", desigKey: desig}},
		{"designation absent", map[string]string{initKey: sysid}},
		{"nothing at all", map[string]string{}},
	} {
		t.Run("does nothing when "+tt.name, func(t *testing.T) {
			cfg, cl, g := spentSetup(t, tt.kv, map[string]int64{initKey: 3, desigKey: 4})
			removed, err := ClearSpentDesignation(context.Background(), cfg, cl)
			if err != nil || removed {
				t.Fatalf("removed = %v err = %v", removed, err)
			}
			if len(g.txns) != 0 {
				t.Errorf("a transaction was sent: %v", g.txns)
			}
		})
	}

	t.Run("a restore stays until the designated node holds the leader lock", func(t *testing.T) {
		leaderKey := auto.PatroniLeaderKey("spent")
		restore := string(auto.NewDesignation("node-b", auto.DesignateRestore, sysid, "node-b", time.Now(), time.Hour).Marshal())
		for _, leader := range []string{"", "node-a"} {
			kv := map[string]string{initKey: sysid, desigKey: restore}
			if leader != "" {
				kv[leaderKey] = leader
			}
			cfg, cl, g := spentSetup(t, kv, map[string]int64{initKey: 3, desigKey: 4, leaderKey: 5})
			removed, err := ClearSpentDesignation(context.Background(), cfg, cl)
			if err != nil || removed || len(g.txns) != 0 {
				t.Fatalf("leader %q: removed = %v err = %v txns = %v", leader, removed, err, g.txns)
			}
		}
		cfg, cl, g := spentSetup(t, map[string]string{initKey: sysid, desigKey: restore, leaderKey: "node-b"},
			map[string]int64{initKey: 3, desigKey: 4, leaderKey: 5})
		removed, err := ClearSpentDesignation(context.Background(), cfg, cl)
		if err != nil || !removed {
			t.Fatalf("removed = %v err = %v", removed, err)
		}
		revs := map[string]string{}
		for _, c := range g.txns[0]["compare"].([]any) {
			m := c.(map[string]any)
			k, _ := base64.StdEncoding.DecodeString(m["key"].(string))
			revs[string(k)] = m["mod_revision"].(string)
		}
		if len(revs) != 3 || revs[leaderKey] != "5" {
			t.Errorf("compares = %v, want the leader key's revision too", revs)
		}
	})

	t.Run("an expired restore is spent once the cluster exists", func(t *testing.T) {
		expired := string(auto.NewDesignation("node-b", auto.DesignateRestore, sysid, "node-b", time.Now().Add(-2*time.Hour), time.Hour).Marshal())
		cfg, cl, _ := spentSetup(t, map[string]string{initKey: sysid, desigKey: expired}, map[string]int64{initKey: 3, desigKey: 4})
		removed, err := ClearSpentDesignation(context.Background(), cfg, cl)
		if err != nil || !removed {
			t.Fatalf("removed = %v err = %v", removed, err)
		}
	})

	t.Run("a failed compare removes nothing", func(t *testing.T) {
		cfg, cl, g := spentSetup(t, map[string]string{initKey: sysid, desigKey: desig},
			map[string]int64{initKey: 1, desigKey: 2})
		g.failCompare = true
		removed, err := ClearSpentDesignation(context.Background(), cfg, cl)
		if err != nil || removed {
			t.Fatalf("removed = %v err = %v", removed, err)
		}
		if _, still := g.kv[desigKey]; !still {
			t.Error("the designation was deleted")
		}
	})

	t.Run("an unreachable etcd is an error", func(t *testing.T) {
		cfg := config.Default()
		cfg.Auto.Cluster = "spent"
		ts := httptest.NewServer(http.NotFoundHandler())
		url := ts.URL
		ts.Close()
		removed, err := ClearSpentDesignation(context.Background(), cfg, etcdgw.New([]string{url}, nil, time.Second))
		if err == nil || removed {
			t.Fatalf("removed = %v err = %v", removed, err)
		}
	})
}
