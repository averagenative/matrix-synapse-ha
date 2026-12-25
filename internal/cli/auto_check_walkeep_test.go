package cli

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

func TestWALKeepSizeMB(t *testing.T) {
	for in, want := range map[string]int64{
		"1GB": 1024, "1024MB": 1024, "1024": 1024, "1048576kB": 1024, "1073741824B": 1024, " 1 GB ": 1024,
		"1.5GB": 1536, ".5GB": 512, "0.5TB": 524288, "64MB": 64, "16MB": 16, "16": 16, "8MB": 8, "1.": 1,
	} {
		if got, err := walKeepSizeMB(in); err != nil || got != want {
			t.Errorf("walKeepSizeMB(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "1gb", "1 G", "1GiB", "lots", "-1", "0x400", "1e3MB", "1GB2", "GB"} {
		if got, err := walKeepSizeMB(in); err == nil {
			t.Errorf("walKeepSizeMB(%q) = %d, want an error", in, got)
		}
	}
}

func TestPatroniWALKeep(t *testing.T) {
	for _, tc := range []struct {
		params map[string]string
		want   int64
	}{
		{nil, 128},
		{map[string]string{"max_connections": "200"}, 128},
		{map[string]string{"wal_keep_size": "1GB"}, 1024},
		{map[string]string{"WAL_KEEP_SIZE": "2GB"}, 2048},
		{map[string]string{"wal_keep_size": "8MB"}, 128}, // below 16MB: Patroni drops it
		{map[string]string{"wal_keep_size": "16MB"}, 16},
		{map[string]string{"wal_keep_segments": "64"}, 1024},
		{map[string]string{"wal_keep_size": "8MB", "wal_keep_segments": "64"}, 1024},
		{map[string]string{"wal_keep_size": "512MB", "wal_keep_segments": "64"}, 512},
		{map[string]string{"wal_keep_segments": "0"}, 128},
	} {
		got, err := patroniWALKeep(tc.params)
		if err != nil || got.mb != tc.want {
			t.Errorf("patroniWALKeep(%v) = %+v, %v; want %dMB", tc.params, got, err, tc.want)
		}
	}
	for _, params := range []map[string]string{{"wal_keep_size": "lots"}, {"wal_keep_segments": "64MB"}, {"wal_keep_segments": "x"}} {
		if got, err := patroniWALKeep(params); err == nil {
			t.Errorf("patroniWALKeep(%v) = %+v, want an error", params, got)
		}
	}
}

func TestWALKeepRow(t *testing.T) {
	dc := func(params map[string]string) patroni.DynamicConfig { return patroni.DynamicConfig{Parameters: params} }
	cmd := func(v string) string { return "`" + walKeepEditCommand(v) + "`" }
	for _, tc := range []struct {
		name     string
		want     map[string]string
		wantErr  error
		have     patroni.DynamicConfig
		haveErr  error
		result   string
		contains []string
		absent   []string
	}{
		{name: "same text", want: map[string]string{"wal_keep_size": "1GB"}, have: dc(map[string]string{"wal_keep_size": "1GB"}),
			result: resOK, contains: []string{"1024MB", "as this node renders"}},
		{name: "1GB and 1024MB", want: map[string]string{"wal_keep_size": "1GB"}, have: dc(map[string]string{"wal_keep_size": "1024MB"}),
			result: resOK},
		{name: "a number in etcd", want: map[string]string{"wal_keep_size": "1GB"}, have: dc(map[string]string{"wal_keep_size": "1024"}),
			result: resOK},
		{name: "segments in etcd", want: map[string]string{"wal_keep_size": "1GB"}, have: dc(map[string]string{"wal_keep_segments": "64"}),
			result: resOK, contains: []string{"wal_keep_segments 64"}},
		{name: "the suites' values", want: map[string]string{"wal_keep_size": "64MB"}, have: dc(map[string]string{"wal_keep_size": "64MB"}),
			result: resOK},
		{name: "both ignored below 16MB", want: map[string]string{"wal_keep_size": "8MB"}, have: dc(nil), result: resOK},
		{name: "a cluster from before D46", want: map[string]string{"wal_keep_size": "1GB", "max_slot_wal_keep_size": "8GB"},
			have: dc(map[string]string{"max_slot_wal_keep_size": "8GB", "wal_level": "replica"}), result: resWarn,
			contains: []string{"Patroni runs Postgres with 128MB", "Patroni's default 128MB", "renders 1024MB (wal_keep_size 1GB)",
				"may lack WAL", cmd("1GB"), "Rolling upgrade", "does not change it"}},
		{name: "no parameters in etcd at all", want: map[string]string{"wal_keep_size": "1GB"}, have: dc(nil), result: resWarn,
			contains: []string{cmd("1GB")}},
		{name: "more in etcd", want: map[string]string{"wal_keep_size": "1GB"}, have: dc(map[string]string{"wal_keep_size": "4GB"}),
			result: resWarn, contains: []string{"4096MB", "more than config.yaml asks for", cmd("1GB")}, absent: []string{"may lack"}},
		{name: "this node configures segments", want: map[string]string{"wal_keep_segments": "64"}, have: dc(nil), result: resWarn,
			contains: []string{cmd("1024MB")}},
		{name: "this node writes a space", want: map[string]string{"wal_keep_size": "2 GB"}, have: dc(nil), result: resWarn,
			contains: []string{cmd("2048MB")}},
		{name: "config not readable", want: map[string]string{"wal_keep_size": "1GB"}, haveErr: errors.New("connection refused"),
			result: resSkip, contains: []string{"GET /config", "connection refused"}},
		{name: "parameters not readable", want: map[string]string{"wal_keep_size": "1GB"},
			have: patroni.DynamicConfig{ParametersErr: errors.New("postgresql.parameters is not an object")}, result: resSkip},
		{name: "render error", wantErr: errors.New("parse adopted-parameters.yaml"), have: dc(nil), result: resSkip,
			contains: []string{"adopted-parameters.yaml"}},
		{name: "etcd value unreadable", want: map[string]string{"wal_keep_size": "1GB"}, have: dc(map[string]string{"wal_keep_size": "1 gig"}),
			result: resSkip, contains: []string{"etcd's wal_keep_size", "not compared"}},
		{name: "own value unreadable", want: map[string]string{"wal_keep_size": "1gb"}, have: dc(nil), result: resSkip,
			contains: []string{"this node's wal_keep_size"}},
	} {
		row := walKeepRow(tc.want, tc.wantErr, tc.have, tc.haveErr)
		if row.name != "wal_keep_size" || row.result != tc.result {
			t.Errorf("%s: row %q %s, want %s: %s", tc.name, row.name, row.result, tc.result, row.detail)
		}
		for _, s := range tc.contains {
			if !strings.Contains(row.detail, s) {
				t.Errorf("%s: detail lacks %q: %s", tc.name, s, row.detail)
			}
		}
		for _, s := range tc.absent {
			if strings.Contains(row.detail, s) {
				t.Errorf("%s: detail has %q: %s", tc.name, s, row.detail)
			}
		}
	}
}

// TestWALKeepCheck runs the row against a fake Patroni: the default this
// node renders against a /config from before D46, an equal value, and a
// Patroni that does not answer, which skips within the check's timeout.
func TestWALKeepCheck(t *testing.T) {
	old := patroniCheckTimeout
	patroniCheckTimeout = 300 * time.Millisecond
	t.Cleanup(func() { patroniCheckTimeout = old })
	cfg := config.Config{}
	cfg.Auto.Dir = t.TempDir()
	cfg.Replication.MaxSlotWALKeepSize = "8GB"

	serve := func(body string) *patroni.Client {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/config" {
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			}
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		return &patroni.Client{BaseURL: srv.URL}
	}
	before := `{"ttl":30,"loop_wait":10,"retry_timeout":10,"maximum_lag_on_failover":16777216,"synchronous_mode":false,` +
		`"postgresql":{"use_pg_rewind":true,"use_slots":true,"parameters":{"wal_level":"replica","max_slot_wal_keep_size":"8GB"}}}`
	if row := walKeepCheck(context.Background(), cfg, serve(before)); row.result != resWarn || !strings.Contains(row.detail, walKeepEditCommand("1GB")) {
		t.Errorf("a cluster from before D46: %+v", row)
	}
	after := strings.Replace(before, `"wal_level":"replica"`, `"wal_level":"replica","wal_keep_size":"1GB"`, 1)
	if row := walKeepCheck(context.Background(), cfg, serve(after)); row.result != resOK {
		t.Errorf("a cluster with 1GB: %+v", row)
	}
	cfg.Auto.Patroni.Parameters = map[string]string{"wal_keep_size": "64MB"}
	if row := walKeepCheck(context.Background(), cfg, serve(strings.Replace(after, `"1GB"`, `"64MB"`, 1))); row.result != resOK {
		t.Errorf("the degraded suite's 64MB: %+v", row)
	}

	// patroniChecks has the row once Patroni answers, and not before.
	var configReads int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/patroni":
			_, _ = w.Write([]byte(`{"state":"running","role":"primary","server_version":160004,"timeline":1,"xlog":{"location":1}}`))
		case "/config":
			configReads++
			_, _ = w.Write([]byte(before))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	cfg.Auto.Patroni.Parameters = nil
	cfg.Auto.Patroni.URL = srv.URL
	rows := patroniChecks(context.Background(), cfg, auto.Secrets{}, true)
	if got := rowOf(rows, "wal_keep_size"); got.result != resWarn || configReads != 1 {
		t.Errorf("patroniChecks: wal_keep_size row %+v after %d reads of /config; rows %+v", got, configReads, rows)
	}
	// The same read serves the check_timeline row (D49): before has none.
	if got := rowOf(rows, "check_timeline"); got.result != resWarn || !strings.Contains(got.detail, "is not set") {
		t.Errorf("patroniChecks: check_timeline row %+v; rows %+v", got, rows)
	}
	cfg.Auto.Patroni.URL = "http://127.0.0.1:1"
	if rows := patroniChecks(context.Background(), cfg, auto.Secrets{}, false); rowOf(rows, "wal_keep_size").name != "" {
		t.Errorf("patroniChecks without Patroni: %+v", rows)
	}

	hang := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-hang:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() { close(hang); slow.Close() })
	start := time.Now()
	row := walKeepCheck(context.Background(), cfg, &patroni.Client{BaseURL: slow.URL})
	if took := time.Since(start); row.result != resSkip || took > patroniCheckTimeout+time.Second {
		t.Errorf("a Patroni that does not answer: %+v after %v", row, took)
	}
}

func TestCheckTimelineRow(t *testing.T) {
	for _, c := range []struct {
		name   string
		dc     patroni.DynamicConfig
		err    error
		result string
		detail string
	}{
		{"true", patroni.DynamicConfig{CheckTimeline: true}, nil, resOK, "true in Patroni's dynamic configuration"},
		{"false", patroni.DynamicConfig{}, nil, resWarn, "check_timeline is false in Patroni's dynamic configuration"},
		{"missing", patroni.DynamicConfig{Missing: []string{"check_timeline"}}, nil, resWarn, "check_timeline is not set"},
		{"unreadable", patroni.DynamicConfig{}, errors.New("no answer"), resSkip, "cannot be read: no answer"},
	} {
		row := checkTimelineRow(c.dc, c.err)
		if row.name != "check_timeline" || row.result != c.result || !strings.Contains(row.detail, c.detail) {
			t.Errorf("%s: %+v", c.name, row)
		}
		if c.result == resWarn && !strings.Contains(row.detail, checkTimelineEditCommand) {
			t.Errorf("%s: the row does not name the command: %s", c.name, row.detail)
		}
	}
}

func rowOf(rows []checkRow, name string) checkRow {
	for _, r := range rows {
		if r.name == name {
			return r
		}
	}
	return checkRow{}
}
