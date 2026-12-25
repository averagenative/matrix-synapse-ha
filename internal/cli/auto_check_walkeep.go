package cli

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// The wal_keep_size row (design D46). Patroni takes wal_keep_size only from
// the dynamic configuration in etcd, which it writes from bootstrap.dcs when
// it creates the cluster, so a cluster created before synha rendered 1GB, or
// one whose value an operator changed with `patronictl edit-config`, runs with
// another value than this node renders. The row reports that and names the
// command; it never fails, and nothing writes the value back.

// walKeepEditCommand is the runbook's command, for value.
func walKeepEditCommand(value string) string {
	return "compose exec -T postgres patronictl -c /run/patroni/patroni.yml edit-config --pg wal_keep_size=" + value + " --force"
}

// Patroni 4.1.5's handling of the two parameters on Postgres 13 and later
// (CMDLINE_OPTIONS and ConfigHandler.get_server_parameters): a wal_keep_size
// below 16MB fails its validator and is dropped, as is a wal_keep_segments
// below 1; without a wal_keep_size, Patroni sets wal_keep_segments x 16MB,
// and without either, 8 x 16MB = 128MB.
const (
	patroniWALKeepMinMB   = 16
	patroniWALKeepDefault = 128
)

var reWALKeepNumber = regexp.MustCompile(`^([0-9]+(?:\.[0-9]*)?|\.[0-9]+)\s*([A-Za-z]*)$`)

// walKeepMBPerUnit converts Postgres's memory units, case-sensitive as
// Postgres and Patroni read them, to MB, wal_keep_size's base unit.
var walKeepMBPerUnit = map[string]float64{"": 1, "B": 1.0 / (1 << 20), "kB": 1.0 / 1024, "MB": 1, "GB": 1024, "TB": 1 << 20}

// walKeepSizeMB reads a wal_keep_size value as Patroni's parse_int(value,
// "MB") does for the forms synha's configuration and patronictl write: a
// decimal number, with or without a fraction, optionally followed by a
// unit, rounded half to even. Anything else is an error, and the row skips
// rather than guess.
func walKeepSizeMB(s string) (int64, error) {
	m := reWALKeepNumber.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil {
		return 0, fmt.Errorf("%q is not a size", s)
	}
	mult, ok := walKeepMBPerUnit[m[2]]
	if !ok {
		return 0, fmt.Errorf("%q has an unknown unit %q (B, kB, MB, GB or TB)", s, m[2])
	}
	v, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a size: %w", s, err)
	}
	return int64(math.RoundToEven(v * mult)), nil
}

// walKeepSegments reads a wal_keep_segments value: a plain count, which
// Patroni rounds as parse_int does.
func walKeepSegments(s string) (int64, error) {
	m := reWALKeepNumber.FindStringSubmatch(strings.TrimSpace(s))
	if m == nil || m[2] != "" {
		return 0, fmt.Errorf("%q is not a count of segments", s)
	}
	v, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a count of segments: %w", s, err)
	}
	return int64(math.RoundToEven(v)), nil
}

// paramFold looks name up as Patroni does, ignoring case.
func paramFold(params map[string]string, name string) (string, bool) {
	if v, ok := params[name]; ok {
		return v, true
	}
	for k, v := range params {
		if strings.EqualFold(k, name) {
			return v, true
		}
	}
	return "", false
}

// walKeep is the wal_keep_size Patroni runs Postgres with for a set of
// dynamic-configuration parameters.
type walKeep struct {
	mb int64
	// how says where the value comes from, for the row.
	how string
	// size is the wal_keep_size as written, when that is what applies.
	size string
}

func patroniWALKeep(params map[string]string) (walKeep, error) {
	var ignored string
	if v, ok := paramFold(params, "wal_keep_size"); ok {
		mb, err := walKeepSizeMB(v)
		if err != nil {
			return walKeep{}, fmt.Errorf("wal_keep_size %w", err)
		}
		if mb >= patroniWALKeepMinMB {
			return walKeep{mb: mb, how: "wal_keep_size " + v, size: v}, nil
		}
		ignored = fmt.Sprintf("wal_keep_size %s, which Patroni ignores below %dMB, so ", v, patroniWALKeepMinMB)
	}
	if v, ok := paramFold(params, "wal_keep_segments"); ok {
		n, err := walKeepSegments(v)
		if err != nil {
			return walKeep{}, fmt.Errorf("wal_keep_segments %w", err)
		}
		if n >= 1 {
			return walKeep{mb: n * 16, how: fmt.Sprintf("%swal_keep_segments %s, which Patroni turns into %dMB", ignored, v, n*16)}, nil
		}
		ignored += fmt.Sprintf("wal_keep_segments %s, which Patroni ignores below 1, so ", v)
	}
	if ignored == "" {
		ignored = "no wal_keep_size, so "
	}
	return walKeep{mb: patroniWALKeepDefault, how: fmt.Sprintf("%sPatroni's default %dMB", ignored, patroniWALKeepDefault)}, nil
}

// walKeepRow compares what Patroni runs with, from etcd's dynamic
// configuration (have, read through GET /config), with what this node
// renders (want). It warns at most.
func walKeepRow(want map[string]string, wantErr error, have patroni.DynamicConfig, haveErr error) checkRow {
	const name = "wal_keep_size"
	switch {
	case haveErr != nil:
		return checkRow{name, resSkip, fmt.Sprintf("Patroni's dynamic configuration (GET /config) cannot be read: %v", haveErr)}
	case have.ParametersErr != nil:
		return checkRow{name, resSkip, fmt.Sprintf("Patroni's dynamic configuration cannot be read: %v", have.ParametersErr)}
	case wantErr != nil:
		return checkRow{name, resSkip, fmt.Sprintf("this node's parameters cannot be rendered: %v", wantErr)}
	}
	h, err := patroniWALKeep(have.Parameters)
	if err != nil {
		return checkRow{name, resSkip, fmt.Sprintf("etcd's %v; not compared", err)}
	}
	w, err := patroniWALKeep(want)
	if err != nil {
		return checkRow{name, resSkip, fmt.Sprintf("this node's %v; not compared", err)}
	}
	if h.mb == w.mb {
		return checkRow{name, resOK, fmt.Sprintf("Patroni runs Postgres with %dMB (etcd: %s), as this node renders", h.mb, h.how)}
	}
	value := w.size
	if value == "" || strings.ContainsAny(value, " \t") {
		value = fmt.Sprintf("%dMB", w.mb)
	}
	what := fmt.Sprintf("Patroni runs Postgres with %dMB (etcd: %s), but this node renders %dMB (%s)", h.mb, h.how, w.mb, w.how)
	fix := fmt.Sprintf("on either data node, run `%s` (runbook \"Rolling upgrade\")", walKeepEditCommand(value))
	if h.mb > w.mb {
		return checkRow{name, resWarn, what + ": pg_wal holds more than config.yaml asks for. If that is on purpose, set " +
			"auto.patroni.parameters.wal_keep_size to etcd's value on both data nodes; otherwise, " + fix}
	}
	return checkRow{name, resWarn, what + ": a node rewound after a failover may lack WAL that this node's value keeps (design D46). " +
		"synha does not change it in a running cluster: " + fix}
}

// walKeepCheck reads both sides for walKeepRow.
func walKeepCheck(ctx context.Context, cfg config.Config, pc *patroni.Client) checkRow {
	have, haveErr := readDynamicConfig(ctx, pc)
	return walKeepCheckWith(cfg, have, haveErr)
}

// walKeepCheckWith is walKeepCheck with Patroni's side already read.
func walKeepCheckWith(cfg config.Config, have patroni.DynamicConfig, haveErr error) checkRow {
	want, wantErr := auto.ClusterParameters(cfg)
	return walKeepRow(want, wantErr, have, haveErr)
}

// readDynamicConfig reads Patroni's dynamic configuration (GET /config) for
// the rows that compare it, once per check.
func readDynamicConfig(ctx context.Context, pc *patroni.Client) (patroni.DynamicConfig, error) {
	pctx, cancel := context.WithTimeout(ctx, patroniCheckTimeout)
	have, haveErr := pc.Config(pctx)
	cancel()
	if errors.Is(haveErr, context.DeadlineExceeded) {
		haveErr = fmt.Errorf("no answer within %v", patroniCheckTimeout)
	}
	return have, haveErr
}

// checkTimelineEditCommand is the command that sets check_timeline at once.
const checkTimelineEditCommand = "compose exec -T postgres patronictl -c /run/patroni/patroni.yml edit-config --set check_timeline=true --force"

// checkTimelineRow reports check_timeline in Patroni's dynamic configuration
// (design D49). synha renders it true for a new cluster, and the leader's
// agent writes it back on an existing one (D22), so a WARN lasts until that
// write; it never fails.
func checkTimelineRow(have patroni.DynamicConfig, haveErr error) checkRow {
	const name = "check_timeline"
	if haveErr != nil {
		return checkRow{name, resSkip, fmt.Sprintf("Patroni's dynamic configuration (GET /config) cannot be read: %v", haveErr)}
	}
	if have.CheckTimeline {
		return checkRow{name, resOK, "true in Patroni's dynamic configuration: a replica behind the cluster's timeline does not take the leader lock"}
	}
	state := "is false"
	if slices.Contains(have.Missing, name) {
		state = "is not set"
	}
	return checkRow{name, resWarn, "check_timeline " + state + " in Patroni's dynamic configuration: a replica on an older " +
		"timeline than the cluster's can take the leader lock in a race and discard the newer leader's writes (design D49). " +
		"The leader's agent writes true back within 5 minutes; to set it now, on either data node run `" +
		checkTimelineEditCommand + "`"}
}
