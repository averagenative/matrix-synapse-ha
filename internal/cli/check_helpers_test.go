package cli

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

func helperConfig() config.Config {
	c := config.Default()
	c.Auto.Cluster = "c1"
	c.Auto.Members = []config.Member{
		{NodeID: "home", Address: "100.64.0.1", Role: config.RoleData},
		{NodeID: "vps", Address: "100.64.0.2", Role: config.RoleData},
		{NodeID: "witness", Address: "100.64.0.3", Role: config.RoleWitness},
	}
	return c
}

func goodMembers(cfg config.Config) []etcdgw.Member {
	var out []etcdgw.Member
	for i, m := range cfg.Auto.Members {
		out = append(out, etcdgw.Member{ID: string(rune('1' + i)), Name: m.NodeID, PeerURLs: []string{auto.EtcdPeerURL(cfg, m)}})
	}
	return out
}

func TestMemberListRow(t *testing.T) {
	cfg := helperConfig()
	for _, tt := range []struct {
		name    string
		change  func([]etcdgw.Member) []etcdgw.Member
		want    string
		mention string
	}{
		{"exactly the members", func(m []etcdgw.Member) []etcdgw.Member { return m }, resOK, "exactly the 3 members"},
		{"an extra member", func(m []etcdgw.Member) []etcdgw.Member {
			return append(m, etcdgw.Member{ID: "9", Name: "ghost", PeerURLs: []string{"https://100.64.9.9:2380"}})
		}, resFail, "synha auto member remove 9"},
		{"an extra member that never started", func(m []etcdgw.Member) []etcdgw.Member {
			return append(m, etcdgw.Member{ID: "9", PeerURLs: []string{"https://100.64.9.9:2380"}})
		}, resFail, "never started"},
		{"a member that is not started", func(m []etcdgw.Member) []etcdgw.Member { m[1].Name = ""; return m }, resWarn, "vps added but not started"},
		{"a missing member", func(m []etcdgw.Member) []etcdgw.Member { return m[:2] }, resFail, "witness (https://100.64.0.3:2380) is not a member"},
		{"a member with another name", func(m []etcdgw.Member) []etcdgw.Member { m[0].Name = "other"; return m }, resFail, "named other, not home"},
		{"two peer URLs", func(m []etcdgw.Member) []etcdgw.Member {
			m[2].PeerURLs = append(m[2].PeerURLs, "https://10.0.0.1:2380")
			return m
		}, resFail, "want only https://100.64.0.3:2380"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			row := memberListRow(cfg, tt.change(goodMembers(cfg)))
			if row.result != tt.want || !strings.Contains(row.detail, tt.mention) {
				t.Errorf("row = %+v, want %s containing %q", row, tt.want, tt.mention)
			}
		})
	}
	t.Run("peer port comes from the configuration", func(t *testing.T) {
		c := helperConfig()
		c.Auto.Etcd.PeerPort = 12380
		if row := memberListRow(c, goodMembers(helperConfig())); row.result != resFail {
			t.Errorf("members on the default peer port passed for peer_port 12380: %+v", row)
		}
		if row := memberListRow(c, goodMembers(c)); row.result != resOK {
			t.Errorf("row = %+v", row)
		}
	})
}

// alarmServer answers /v3/maintenance/alarm with the given alarm names.
func alarmServer(t *testing.T, alarms ...string) *etcdgw.Client {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var list []map[string]any
		for _, a := range alarms {
			list = append(list, map[string]any{"memberID": "7", "alarm": a})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"alarms": list})
	}))
	t.Cleanup(ts.Close)
	return etcdgw.New([]string{ts.URL}, nil, time.Second)
}

func detail(ep string, size int64, errs ...string) etcdgw.StatusDetail {
	return etcdgw.StatusDetail{EndpointStatus: etcdgw.EndpointStatus{Endpoint: "https://" + ep, Reachable: true}, DBSize: size, Errors: errs}
}

func TestEtcdStorageRows(t *testing.T) {
	quota := auto.EtcdQuotaBackendBytes
	for _, tt := range []struct {
		name       string
		alarms     []string
		details    []etcdgw.StatusDetail
		alarmRes   string
		sizeRes    string
		alarmWords string
	}{
		{"quiet", nil, []etcdgw.StatusDetail{detail("a:1", 1<<20)}, resOK, resOK, "none"},
		{"alarm from the alarm list", []string{"NOSPACE"}, []etcdgw.StatusDetail{detail("a:1", 1<<20)}, resFail, resOK, "NOSPACE on member 7"},
		{"alarm in a status", nil, []etcdgw.StatusDetail{detail("a:1", 1<<20, "NOSPACE")}, resFail, resOK, "a:1: NOSPACE"},
		{"60 percent of the quota", nil, []etcdgw.StatusDetail{detail("a:1", quota*6/10), detail("b:1", 1<<20)}, resOK, resWarn, "none"},
		{"49 percent", nil, []etcdgw.StatusDetail{detail("a:1", quota*49/100)}, resOK, resOK, "none"},
		{"50 percent", nil, []etcdgw.StatusDetail{detail("a:1", quota/2)}, resOK, resWarn, "none"},
		{"90 percent", nil, []etcdgw.StatusDetail{detail("a:1", quota*9/10)}, resOK, resFail, "none"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rows := etcdStorageRows(context.Background(), alarmServer(t, tt.alarms...), tt.details)
			if len(rows) != 2 || rows[0].name != "etcd alarms" || rows[1].name != "etcd database size" {
				t.Fatalf("rows = %+v", rows)
			}
			if rows[0].result != tt.alarmRes || !strings.Contains(rows[0].detail, tt.alarmWords) {
				t.Errorf("alarms row = %+v, want %s containing %q", rows[0], tt.alarmRes, tt.alarmWords)
			}
			if rows[1].result != tt.sizeRes {
				t.Errorf("size row = %+v, want %s", rows[1], tt.sizeRes)
			}
		})
	}
	t.Run("alarm list not readable", func(t *testing.T) {
		cl := etcdgw.New([]string{"http://127.0.0.1:1"}, nil, 100*time.Millisecond)
		rows := etcdStorageRows(context.Background(), cl, []etcdgw.StatusDetail{detail("a:1", 0)})
		if rows[0].result != resSkip {
			t.Errorf("alarms row = %+v", rows[0])
		}
	})
}

func clockDetail(skew time.Duration) etcdgw.StatusDetail {
	sent := time.Now()
	d := detail("a:1", 0)
	d.SentAt, d.RTT = sent, 20*time.Millisecond
	// The Date header has one-second resolution; the server's clock was
	// skew ahead when it answered.
	d.Date = sent.Add(skew).Truncate(time.Second)
	return d
}

func TestClockRow(t *testing.T) {
	for _, tt := range []struct {
		name    string
		details []etcdgw.StatusDetail
		want    string
	}{
		{"in sync", []etcdgw.StatusDetail{clockDetail(0)}, resOK},
		{"a second ahead", []etcdgw.StatusDetail{clockDetail(time.Second)}, resOK},
		{"10 seconds ahead", []etcdgw.StatusDetail{clockDetail(10 * time.Second)}, resWarn},
		{"10 seconds behind", []etcdgw.StatusDetail{clockDetail(-10 * time.Second)}, resWarn},
		{"one of three is off", []etcdgw.StatusDetail{clockDetail(0), clockDetail(0), clockDetail(-time.Minute)}, resWarn},
		{"no Date header", []etcdgw.StatusDetail{detail("a:1", 0)}, resSkip},
		{"unreachable members are not measured", []etcdgw.StatusDetail{{EndpointStatus: etcdgw.EndpointStatus{Endpoint: "https://a:1"}}}, resSkip},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if row := clockRow(tt.details); row.result != tt.want {
				t.Errorf("row = %+v, want %s", row, tt.want)
			}
		})
	}
	row := clockRow([]etcdgw.StatusDetail{clockDetail(10 * time.Second)})
	if !strings.Contains(row.detail, "a:1") || !strings.Contains(row.detail, "NTP") {
		t.Errorf("detail = %q", row.detail)
	}
}

func TestParseSize(t *testing.T) {
	for _, tt := range []struct {
		in      string
		want    int64
		limited bool
	}{
		{"8GB", 8 << 30, true},
		{"512MB", 512 << 20, true},
		{"1TB", 1 << 40, true},
		{"64kB", 64 << 10, true},
		{"100B", 100, true},
		{"16", 16 << 20, true}, // Postgres reads a bare number in the parameter's own unit; megabytes here
		{" 2 GB ", 2 << 30, true},
		{"-1", 0, false},
		{"", 0, false},
		{"lots", 0, false},
		{"8 GiB", 0, false},
	} {
		got, limited := parseSize(tt.in)
		if got != tt.want || limited != tt.limited {
			t.Errorf("parseSize(%q) = %d, %v; want %d, %v", tt.in, got, limited, tt.want, tt.limited)
		}
	}
}

func TestAssessSlots(t *testing.T) {
	gb := int64(1) << 30
	for _, tt := range []struct {
		name  string
		slots []postgres.Slot
		want  []slotIssue // fail flag only, and a word in the text
		words []string
	}{
		{"nothing", []postgres.Slot{{Name: "a", Active: true, WALStatus: "reserved", RetainedBytes: 1 << 20}}, nil, nil},
		{"lost", []postgres.Slot{{Name: "a", WALStatus: "lost"}}, []slotIssue{{fail: true}}, []string{"invalidated"}},
		{"unreserved", []postgres.Slot{{Name: "a", Active: true, WALStatus: "unreserved", RetainedBytes: 7 * gb}}, []slotIssue{{}}, []string{"unreserved"}},
		{"more than half of the limit", []postgres.Slot{{Name: "a", Active: true, WALStatus: "extended", RetainedBytes: 5 * gb}}, []slotIssue{{}}, []string{"more than half of max_slot_wal_keep_size (8GB)"}},
		{"exactly half", []postgres.Slot{{Name: "a", Active: true, WALStatus: "extended", RetainedBytes: 4 * gb}}, nil, nil},
		{"unused and large", []postgres.Slot{{Name: "a", WALStatus: "reserved", RetainedBytes: 2 * gb}}, []slotIssue{{}}, []string{"not in use"}},
		{"unused and small", []postgres.Slot{{Name: "a", WALStatus: "reserved", RetainedBytes: 1 << 20}}, nil, nil},
		{"lost wins over size", []postgres.Slot{{Name: "a", WALStatus: "lost", RetainedBytes: 7 * gb}}, []slotIssue{{fail: true}}, []string{"lost"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := assessSlots(tt.slots, "8GB")
			if len(got) != len(tt.want) {
				t.Fatalf("issues = %+v, want %d", got, len(tt.want))
			}
			for i := range got {
				if got[i].fail != tt.want[i].fail || !strings.Contains(got[i].text, tt.words[i]) {
					t.Errorf("issue %d = %+v, want fail=%v containing %q", i, got[i], tt.want[i].fail, tt.words[i])
				}
			}
		})
	}
	t.Run("no limit configured", func(t *testing.T) {
		got := assessSlots([]postgres.Slot{{Name: "a", Active: true, WALStatus: "extended", RetainedBytes: 100 << 30}}, "-1")
		if len(got) != 0 {
			t.Errorf("issues = %+v", got)
		}
	})
}

func TestSlotRows(t *testing.T) {
	cfg := helperConfig()
	rows := slotRows(cfg, []postgres.Slot{{Name: "a", Active: true, WALStatus: "reserved"}})
	if len(rows) != 1 || rows[0].result != resOK {
		t.Errorf("rows = %+v", rows)
	}
	rows = slotRows(cfg, []postgres.Slot{{Name: "a", WALStatus: "lost"}, {Name: "b", WALStatus: "unreserved"}})
	if len(rows) != 2 || rows[0].result != resFail || rows[1].result != resWarn {
		t.Errorf("rows = %+v", rows)
	}
}

func TestDescribeBootstrap(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	live := auto.NewDesignation("home", auto.DesignateAdopt, "7000000000000000001", "me", now, time.Hour)
	old := auto.NewDesignation("home", auto.DesignateNew, "", "me", now.Add(-2*time.Hour), time.Hour)
	for _, tt := range []struct {
		name string
		st   bootstrapState
		want []string
	}{
		{"nothing", bootstrapState{}, []string{"Cluster: not in etcd yet.", "Designation: none."}},
		{"cluster exists", bootstrapState{initFound: true, initialized: "7000000000000000001"}, []string{"exists in etcd, system identifier 7000000000000000001"}},
		{"being created", bootstrapState{initFound: true, initialized: ""}, []string{"being created"}},
		{"a designation", bootstrapState{desig: &live}, []string{"home may adopt its data until", "system identifier 7000000000000000001"}},
		{"a new-database designation", bootstrapState{desig: &auto.Designation{Node: "home", Mode: auto.DesignateNew, ExpiresUnix: now.Add(time.Hour).Unix(), Expires: "x"}}, []string{"home may create a new database until x."}},
		{"an expired designation", bootstrapState{desig: &old}, []string{"expired"}},
		{"an unreadable designation", bootstrapState{desig: &auto.Designation{}, desigErr: context.Canceled}, []string{"unreadable"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := describeBootstrap(tt.st, now)
			for _, w := range tt.want {
				if !strings.Contains(got, w) {
					t.Errorf("describeBootstrap = %q, want it to contain %q", got, w)
				}
			}
		})
	}
}

func TestRenderDrift(t *testing.T) {
	n := newAutoNode(t, "home", cgnatAddrs)
	if err := auto.Init(n.cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	secrets, err := auto.LoadSecrets(n.cfg.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if rows := renderDrift(n.cfg, secrets); len(rows) != 1 || rows[0].result != resOK {
		t.Fatalf("right after init: %+v", rows)
	}
	cfg := n.cfg
	cfg.Auto.Patroni.TTL = 60 * time.Second
	rows := renderDrift(cfg, secrets)
	if len(rows) != 1 || rows[0].result != resWarn || !strings.Contains(rows[0].detail, "patroni/patroni.yml") || strings.Contains(rows[0].detail, "etcd.env") {
		t.Fatalf("after a ttl change: %+v", rows)
	}
	cfg.Auto.Etcd.PeerPort = 12380
	rows = renderDrift(cfg, secrets)
	if !strings.Contains(rows[0].detail, "etcd.env") {
		t.Fatalf("after a peer port change: %+v", rows)
	}
	// A configuration that does not render is a failure.
	bad := n.cfg
	bad.Auto.Patroni.Parameters = map[string]string{"Not A Name": "1"}
	if rows := renderDrift(bad, secrets); rows[0].result != resFail {
		t.Fatalf("an unrenderable configuration: %+v", rows)
	}
	// A witness has no patroni.yml.
	w := newAutoNode(t, "witness", cgnatAddrs)
	if err := auto.WriteFile(auto.Path(w.cfg.Auto.Dir, auto.FileEtcdEnv), mustEnv(t, w.cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if rows := renderDrift(w.cfg, auto.Secrets{}); len(rows) != 1 || rows[0].result != resOK {
		t.Fatalf("witness: %+v", rows)
	}
}

func mustEnv(t *testing.T, cfg config.Config) []byte {
	t.Helper()
	b, err := auto.EtcdEnv(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBytesText(t *testing.T) {
	for in, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 2 << 30: "2.0 GiB", 3 << 20: "3.0 MiB"} {
		if got := bytesText(in); got != want {
			t.Errorf("bytesText(%d) = %q, want %q", in, got, want)
		}
	}
}
