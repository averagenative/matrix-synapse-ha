package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

type checkRow struct {
	name, result, detail string
}

const (
	resOK   = "ok"
	resFail = "FAIL"
	resWarn = "warn"
	resSkip = "skip"
)

func (a *app) autoCheckCommand() *cobra.Command {
	var needPatroni bool
	cmd := &cobra.Command{
		Use:   "check",
		Short: "Check this node's automatic-mode setup (read-only)",
		Long: "Checks the configuration; the cluster material and that the generated files match config.yaml; the " +
			"certificates (FAIL within 30 days of expiry, warn within 90); every member's etcd over mutual TLS, " +
			"quorum, that the etcd member list is exactly auto.members, one cluster ID, alarms (NOSPACE, CORRUPT), " +
			"the database size against the quota, clock skew and version skew between the nodes; where etcd's " +
			"leadership is and what the local agent's placement makes of it (skipped when the agent does not " +
			"answer); whether the " +
			"cluster exists in etcd or who is designated to create it; and on a data node Patroni, the wal_keep_size " +
			"in Patroni's dynamic configuration against this node's (warn only), the Patroni and " +
			"Postgres versions of both data nodes, the rewind and replication roles, md5 passwords and the " +
			"replication slots. Prints a table and exits with status 1 when something FAILs. Patroni is only " +
			"required with --patroni, because before the Patroni container is started it cannot answer. Nothing is changed.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			rows := a.runChecks(cmd.Context(), needPatroni)
			failed := 0
			tw := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			_, _ = fmt.Fprintln(tw, "CHECK\tRESULT\tDETAIL")
			for _, r := range rows {
				_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\n", r.name, r.result, r.detail)
				if r.result == resFail {
					failed++
				}
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			if failed > 0 {
				_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "%d check(s) failed.\n", failed)
				return &ExitError{Code: 1}
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&needPatroni, "patroni", false, "also require the local Patroni REST API to answer (use after the Patroni container is started)")
	return cmd
}

// etcdCheckTimeout bounds the wait for each etcd member; a variable for tests.
var etcdCheckTimeout = 5 * time.Second

// etcdMemberTimeout bounds one membership change (member add or remove). etcd
// answers it only once the change is committed and applied, which needs a
// disk sync on a majority and can take longer than a read: on a slow disk
// the end-to-end suite saw a removal answered after more than 5 s, which
// etcdCheckTimeout had already given up on. etcd's own wait for a proposal
// is 5 s plus two election timeouts (15 s with auto.etcd's 5 s); this is
// longer, so that the answer, not a guess, decides. A variable for tests.
var etcdMemberTimeout = 30 * time.Second

// etcdLeaderCheckTimeout bounds the wait for the local agent's status, which
// the row "etcd leadership" shows; a variable for tests.
var etcdLeaderCheckTimeout = 5 * time.Second

// patroniCheckTimeout bounds the wait for Patroni's REST API; a variable for tests.
var patroniCheckTimeout = 5 * time.Second

// postgresCheckTimeout bounds the queries against the local Postgres.
var postgresCheckTimeout = time.Minute

// Thresholds.
const (
	clockSkewWarn  = 3 * time.Second
	dbSizeWarnPct  = 50
	dbSizeFailPct  = 80
	slotRetainWarn = int64(1) << 30
)

func (a *app) runChecks(ctx context.Context, needPatroni bool) []checkRow {
	var rows []checkRow
	add := func(name, result, format string, args ...any) {
		rows = append(rows, checkRow{name, result, fmt.Sprintf(format, args...)})
	}
	cfg, err := config.Load(a.configPath)
	if err != nil {
		add("configuration", resFail, "%v", err)
		return rows
	}
	note := ""
	manual := cfg.Mode == config.ModeManual
	if manual {
		// A manual-mode node that is being migrated: check it as an
		// automatic-mode data node.
		cfg.Mode = config.ModeAuto
		if err := cfg.Validate(); err != nil {
			add("configuration", resFail, "mode is manual and the configuration is not complete for automatic mode: %v", err)
			return rows
		}
		note = " (still manual: checked as automatic)"
	}
	self, _ := cfg.Self()
	if cfg.Mode != config.ModeAuto && cfg.Mode != config.ModeWitness {
		add("configuration", resFail, "mode is %q; automatic mode needs mode: auto (data node) or witness", cfg.Mode)
		return rows
	}
	add("configuration", resOK, "mode %s%s, node %s (%s) at %s, cluster %q", cfg.Mode, note, self.NodeID, self.Role, self.Address, cfg.Auto.Cluster)
	// Asked now, answered alongside the etcd checks.
	leaderRow := a.etcdLeaderRowAsync(ctx)

	broken := false
	for _, f := range auto.CheckMaterial(cfg, time.Now()) {
		res := resOK
		switch {
		case !f.OK:
			res, broken = resFail, true
		case f.Warn:
			res = resWarn
		}
		add(f.Check, res, "%s", f.Detail)
	}
	if broken {
		add("etcd", resSkip, "not checked: the cluster material is incomplete")
		return rows
	}
	rt, err := auto.LoadRuntime(cfg.Auto.Dir)
	if err != nil {
		add("etcd", resFail, "%v", err)
		return rows
	}
	rows = append(rows, renderDrift(cfg, rt.Secrets)...)

	cl := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, etcdCheckTimeout)
	// The read-time row and the timelines row ask etcd on their own and need
	// nothing from etcdChecks: start them with it (D56). The timelines row's
	// Patroni half is a local call.
	var readRow, tlRow checkRow
	var pwg sync.WaitGroup
	pwg.Add(1)
	go func() {
		defer pwg.Done()
		readRow = etcdReadRow(ctx, cfg, func(ep string, timeout time.Duration) *etcdgw.Client {
			return etcdgw.New([]string{ep}, rt.TLS, timeout)
		})
	}()
	withTimeline := self.Role == config.RoleData && cfg.Mode == config.ModeAuto
	if withTimeline {
		pwg.Add(1)
		go func() {
			defer pwg.Done()
			tlRow = timelineRow(ctx, cfg, cl, rt.Secrets)
		}()
	}
	rows = append(rows, etcdChecks(ctx, cfg, cl)...)
	pwg.Wait()
	rows = append(rows, readRow)
	rows = append(rows, leaderRow())
	if self.Role != config.RoleData {
		return rows
	}

	if cfg.Mode == config.ModeAuto {
		rows = append(rows, lapseRow(cfg))
	}
	rows = append(rows, patroniChecks(ctx, cfg, rt.Secrets, needPatroni)...)
	if withTimeline {
		rows = append(rows, tlRow)
	}
	rows = append(rows, postgresChecks(ctx, cfg, rt.Secrets, manual)...)
	rows = append(rows, startGateRow(ctx, cfg, manual))
	return rows
}

// renderDrift compares the generated files with what config.yaml renders
// now.
func renderDrift(cfg config.Config, s auto.Secrets) []checkRow {
	var stale []string
	var errs []string
	cmp := func(name string, want []byte, err error) {
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", name, err))
			return
		}
		have, _ := os.ReadFile(auto.Path(cfg.Auto.Dir, name))
		if string(have) != string(want) {
			stale = append(stale, name)
		}
	}
	env, err := auto.EtcdEnv(cfg)
	cmp(auto.FileEtcdEnv, env, err)
	if self, _ := cfg.Self(); self.Role == config.RoleData {
		yml, err := auto.RenderPatroni(cfg, s)
		cmp(auto.DirPatroni+"/"+auto.FilePatroniConfig, yml, err)
	}
	switch {
	case len(errs) > 0:
		return []checkRow{{"generated files", resFail, "config.yaml does not render: " + strings.Join(errs, "; ")}}
	case len(stale) > 0:
		return []checkRow{{"generated files", resWarn, fmt.Sprintf("%s differ from what config.yaml renders now: run `synha auto render` "+
			"and restart as it says (on a running cluster, see the README first)", strings.Join(stale, ", "))}}
	}
	return []checkRow{{"generated files", resOK, "etcd.env and patroni.yml match config.yaml"}}
}

// etcdChecks checks every member's etcd and the cluster as a whole.
func etcdChecks(ctx context.Context, cfg config.Config, cl *etcdgw.Client) []checkRow {
	var rows []checkRow
	add := func(name, result, format string, args ...any) {
		rows = append(rows, checkRow{name, result, fmt.Sprintf(format, args...)})
	}
	// The probes below read different things and none feeds another: each
	// is asked at once, so a member that does not answer costs one timeout
	// for the whole command, not one per probe (D56). Each goroutine writes
	// only its own variables, which are read after wg.Wait.
	var (
		wg        sync.WaitGroup
		details   []etcdgw.StatusDetail
		members   []etcdgw.Member
		merr      error
		alarmList []etcdgw.Alarm
		alarmErr  error
		versions1 []etcdgw.VersionInfo
		nodeRow   checkRow
		bootRow   checkRow
	)
	probe := func(f func(context.Context)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, etcdCheckTimeout+time.Second)
			defer cancel()
			f(pctx)
		}()
	}
	probe(func(c context.Context) { details = cl.StatusDetails(c) })
	probe(func(c context.Context) { members, merr = cl.Members(c) })
	probe(func(c context.Context) { alarmList, alarmErr = cl.Alarms(c) })
	probe(func(c context.Context) { versions1 = cl.ClusterVersions(c) })
	probe(func(c context.Context) { nodeRow = nodeVersionRow(c, cfg, cl) })
	probe(func(c context.Context) { bootRow = bootstrapRow(c, cfg, cl) })
	wg.Wait()
	statuses := make([]etcdgw.EndpointStatus, len(details))
	for i, d := range details {
		statuses[i] = d.EndpointStatus
	}
	q := etcdgw.Summarise(statuses)

	versions, clusterIDs := map[string][]string{}, map[string][]string{}
	for _, d := range details {
		name := "etcd " + strings.TrimPrefix(d.Endpoint, "https://")
		// The node's own member: the operator is on the machine that can
		// say why it does not answer.
		own := ""
		if eps := cfg.EtcdEndpoints(); len(eps) > 0 && d.Endpoint == eps[0] {
			own = "; this is this node's own member: `compose logs etcd` says why. A member that lost its data " +
				"refuses to start (\"cannot fetch cluster info from peer urls\"): see \"An etcd member lost its data\" in the runbooks"
		}
		switch {
		case d.Reachable:
			add(name, resOK, "member %s, etcd %s, leader %s, database %s (%s in use)", d.MemberID, d.Version, d.LeaderID,
				bytesText(d.DBSize), bytesText(d.DBSizeInUse))
			versions[d.Version] = append(versions[d.Version], d.Endpoint)
			if d.ClusterID != "" {
				clusterIDs[d.ClusterID] = append(clusterIDs[d.ClusterID], d.Endpoint)
			}
		case q.HasQuorum:
			add(name, resWarn, "not reachable: %s; the cluster works but cannot lose another member%s", d.Err, own)
		default:
			add(name, resFail, "not reachable: %s%s", d.Err, own)
		}
	}

	// The member list, which is what quorum is really counted over.
	total := q.Total
	if merr == nil && len(members) > total {
		total = len(members)
	}
	majority := total/2 + 1
	switch {
	case q.Healthy < majority:
		add("etcd quorum", resFail, "%d of %d members agree on a leader; a majority (%d) is needed. Start etcd on every member.", q.Healthy, total, majority)
	case q.Healthy-majority < 1:
		add("etcd quorum", resWarn, "%d of %d members; the cluster cannot lose another member", q.Healthy, total)
	default:
		add("etcd quorum", resOK, "%d of %d members; can lose %d more", q.Healthy, total, q.Healthy-majority)
	}
	if merr != nil {
		add("etcd members", resSkip, "member list not readable: %v", merr)
	} else {
		rows = append(rows, memberListRow(cfg, members))
	}

	switch len(clusterIDs) {
	case 0:
		add("etcd cluster ID", resSkip, "no member answered with a cluster ID")
	case 1:
		for id := range clusterIDs {
			add("etcd cluster ID", resOK, "every member that answers reports cluster %s", id)
		}
	default:
		var parts []string
		for id, eps := range clusterIDs {
			parts = append(parts, fmt.Sprintf("%s at %s", id, strings.Join(eps, ", ")))
		}
		slices.Sort(parts)
		add("etcd cluster ID", resFail, "members report different clusters (%s): they were bootstrapped separately. See \"Restore after losing etcd\" in the README", strings.Join(parts, "; "))
	}

	rows = append(rows, etcdStorageRowsFrom(alarmList, alarmErr, details)...)
	rows = append(rows, clockRow(details))

	if len(versions) > 1 {
		var parts []string
		for v, eps := range versions {
			parts = append(parts, v+" at "+strings.Join(eps, ", "))
		}
		slices.Sort(parts)
		add("etcd versions", resWarn, "members run different etcd versions (%s); finish the rolling upgrade", strings.Join(parts, "; "))
	}
	rows = append(rows, clusterVersionRow(versions1), nodeRow, bootRow)
	return rows
}

// memberListRow compares etcd's member list with auto.members.
func memberListRow(cfg config.Config, members []etcdgw.Member) checkRow {
	var problems, pending []string
	matched := map[string]bool{}
	for _, m := range cfg.Auto.Members {
		url := auto.EtcdPeerURL(cfg, m)
		i := slices.IndexFunc(members, func(e etcdgw.Member) bool { return slices.Contains(e.PeerURLs, url) })
		switch {
		case i < 0:
			problems = append(problems, fmt.Sprintf("%s (%s) is not a member", m.NodeID, url))
		case members[i].Name == "":
			pending = append(pending, m.NodeID)
			matched[members[i].ID] = true
		case members[i].Name != m.NodeID:
			problems = append(problems, fmt.Sprintf("the member at %s is named %s, not %s", url, members[i].Name, m.NodeID))
			matched[members[i].ID] = true
		default:
			matched[members[i].ID] = true
			if len(members[i].PeerURLs) != 1 {
				problems = append(problems, fmt.Sprintf("%s has peer URLs %v; want only %s", m.NodeID, members[i].PeerURLs, url))
			}
		}
	}
	for _, e := range members {
		if !matched[e.ID] {
			problems = append(problems, fmt.Sprintf("member %s (%s, %s) is not in auto.members and counts toward quorum: remove it with "+
				"`synha auto member remove %s`", e.ID, orDefaultStr(e.Name, "never started"), strings.Join(e.PeerURLs, ","), e.ID))
		}
	}
	switch {
	case len(problems) > 0:
		return checkRow{"etcd members", resFail, strings.Join(problems, "; ")}
	case len(pending) > 0:
		return checkRow{"etcd members", resWarn, fmt.Sprintf("%s added but not started yet: run `synha auto member rejoin` there and recreate its etcd container", strings.Join(pending, ", "))}
	}
	return checkRow{"etcd members", resOK, fmt.Sprintf("exactly the %d members of auto.members", len(cfg.Auto.Members))}
}

// etcdStorageRows reports alarms and the database size against the quota.
func etcdStorageRows(ctx context.Context, cl *etcdgw.Client, details []etcdgw.StatusDetail) []checkRow {
	actx, cancel := context.WithTimeout(ctx, etcdCheckTimeout+time.Second)
	list, err := cl.Alarms(actx)
	cancel()
	return etcdStorageRowsFrom(list, err, details)
}

// etcdStorageRowsFrom makes the rows from alarms already read.
func etcdStorageRowsFrom(list []etcdgw.Alarm, err error, details []etcdgw.StatusDetail) []checkRow {
	var rows []checkRow
	var alarms []string
	for _, d := range details {
		for _, e := range d.Errors {
			alarms = append(alarms, fmt.Sprintf("%s: %s", strings.TrimPrefix(d.Endpoint, "https://"), e))
		}
	}
	for _, al := range list {
		alarms = append(alarms, fmt.Sprintf("%s on member %s", al.Type, al.MemberID))
	}
	switch {
	case len(alarms) > 0:
		rows = append(rows, checkRow{"etcd alarms", resFail, "active: " + strings.Join(alarms, "; ") +
			". etcd refuses writes until the cause is fixed and the alarm disarmed: see \"etcd is out of space\" in the README"})
	case err != nil:
		rows = append(rows, checkRow{"etcd alarms", resSkip, "not readable: " + err.Error()})
	default:
		rows = append(rows, checkRow{"etcd alarms", resOK, "none"})
	}
	var largest int64
	measured := 0
	for _, d := range details {
		if d.Reachable {
			measured++
			largest = max(largest, d.DBSize)
		}
	}
	if measured == 0 {
		return append(rows, checkRow{"etcd database size", resSkip, "no member answered, so no size was read"})
	}
	pct := int(largest * 100 / auto.EtcdQuotaBackendBytes)
	detail := fmt.Sprintf("largest database %s of the %s quota (%d%%)", bytesText(largest), bytesText(auto.EtcdQuotaBackendBytes), pct)
	switch {
	case pct >= dbSizeFailPct:
		rows = append(rows, checkRow{"etcd database size", resFail, detail + "; compact and defragment now (README)"})
	case pct >= dbSizeWarnPct:
		rows = append(rows, checkRow{"etcd database size", resWarn, detail + "; check that compaction runs, then defragment (README)"})
	default:
		rows = append(rows, checkRow{"etcd database size", resOK, detail})
	}
	return rows
}

// clockRow estimates each member's clock offset from the Date header of its
// status reply: the server's clock lies in [Date, Date+1s), read about
// halfway through the round trip.
func clockRow(details []etcdgw.StatusDetail) checkRow {
	var worst time.Duration
	var worstAt string
	measured := 0
	for _, d := range details {
		if !d.Reachable || d.Date.IsZero() || d.SentAt.IsZero() {
			continue
		}
		measured++
		local := d.SentAt.Add(d.RTT / 2)
		offset := d.Date.Add(500 * time.Millisecond).Sub(local)
		// The smallest offset consistent with the measurement.
		least := time.Duration(math.Abs(float64(offset))) - 500*time.Millisecond - d.RTT/2
		if least > worst {
			worst, worstAt = least, strings.TrimPrefix(d.Endpoint, "https://")
		}
	}
	switch {
	case measured == 0:
		return checkRow{"clocks", resSkip, "no member's reply carried a Date header"}
	case worst > clockSkewWarn:
		return checkRow{"clocks", resWarn, fmt.Sprintf("the clock at %s differs from this node's by at least %s; keep all three in sync "+
			"(NTP): certificates are checked against the clock, and logs are compared by it", worstAt, worst.Round(time.Second))}
	}
	return checkRow{"clocks", resOK, fmt.Sprintf("%d member(s) within %s of this node's clock", measured, clockSkewWarn)}
}

// nodeVersionRow compares the synha versions the agents publish in etcd.
func nodeVersionRow(ctx context.Context, cfg config.Config, cl *etcdgw.Client) checkRow {
	cctx, cancel := context.WithTimeout(ctx, etcdCheckTimeout+time.Second)
	kvs, err := cl.GetPrefix(cctx, agent.NodeRecordPrefix(cfg.Auto.Cluster))
	cancel()
	if err != nil {
		return checkRow{"synha versions", resSkip, "node records not readable: " + err.Error()}
	}
	got := map[string]agent.NodeRecord{}
	for _, kv := range kvs {
		var r agent.NodeRecord
		if json.Unmarshal(kv.Value, &r) == nil && r.Node != "" {
			got[r.Node] = r
		}
	}
	var differ, missing []string
	for _, m := range cfg.Auto.Members {
		r, ok := got[m.NodeID]
		switch {
		case !ok:
			missing = append(missing, m.NodeID)
		case r.Version != version.Version:
			differ = append(differ, fmt.Sprintf("%s runs %s", m.NodeID, r.Version))
		}
	}
	switch {
	case len(differ) > 0:
		return checkRow{"synha versions", resWarn, fmt.Sprintf("this command is %s, but %s; run the same version on all three", version.Version, strings.Join(differ, ", "))}
	case len(missing) > 0:
		return checkRow{"synha versions", resWarn, fmt.Sprintf("no record from %s yet (an agent publishes one a few seconds after it starts)", strings.Join(missing, ", "))}
	}
	return checkRow{"synha versions", resOK, "all three agents run " + version.Version}
}

func bootstrapRow(ctx context.Context, cfg config.Config, cl *etcdgw.Client) checkRow {
	cctx, cancel := context.WithTimeout(ctx, etcdCheckTimeout+time.Second)
	defer cancel()
	st, err := readBootstrapState(cctx, cfg, cl)
	if err != nil {
		return checkRow{"cluster in etcd", resSkip, err.Error()}
	}
	_, _, lock, err := cl.Get(cctx, auto.PatroniLeaderKey(cfg.Auto.Cluster))
	if err != nil {
		return checkRow{"cluster in etcd", resSkip, "read Patroni's leader key: " + err.Error()}
	}
	return assessBootstrap(st, lock, time.Now())
}

// assessBootstrap turns the bootstrap state into a check row. lock is whether
// Patroni's leader key exists.
func assessBootstrap(st bootstrapState, lock bool, now time.Time) checkRow {
	desc := describeBootstrap(st, now)
	initialized := st.initFound && auto.ValidSysID(st.initialized)
	switch {
	case initialized && st.desig != nil:
		return checkRow{"cluster in etcd", resWarn, desc + " The designation is left over: it is ignored while the cluster " +
			"exists, and the agents remove it; `synha auto bootstrap clear` removes it now"}
	case initialized:
		return checkRow{"cluster in etcd", resOK, desc}
	case lock:
		return checkRow{"cluster in etcd", resWarn, desc + " But Patroni's leader key exists: a Patroni leads a cluster that " +
			"is not registered (was `patronictl remove` run?). Do not designate a node before you know why"}
	case st.desig != nil && st.desigErr == nil && st.desig.Expired(now):
		return checkRow{"cluster in etcd", resWarn, desc + " Designate again if a node waits for it"}
	case st.desig != nil && st.desigErr != nil:
		return checkRow{"cluster in etcd", resWarn, desc}
	}
	return checkRow{"cluster in etcd", resOK, desc}
}

// etcdLeaderRowAsync asks the local agent for its status in the background
// and returns a function that makes the row "etcd leadership" from the
// answer. That function returns at the latest etcdLeaderCheckTimeout after
// the question, with a skip when the agent has not answered by then, so a
// slow or hung agent adds no more than that to `auto check`, and one that
// is not running adds nothing.
func (a *app) etcdLeaderRowAsync(ctx context.Context) func() checkRow {
	deadline := time.Now().Add(etcdLeaderCheckTimeout)
	ch := make(chan checkRow, 1)
	go func() {
		var rep agent.StatusReport
		err := a.call(ctx, http.MethodGet, agent.RouteStatus, etcdLeaderCheckTimeout, nil, &rep)
		ch <- etcdLeaderRow(rep, err)
	}()
	return func() checkRow {
		// An answer that is in counts, even when the other checks took
		// longer than the timeout.
		select {
		case r := <-ch:
			return r
		default:
		}
		t := time.NewTimer(time.Until(deadline))
		defer t.Stop()
		select {
		case r := <-ch:
			return r
		case <-t.C:
			return etcdLeaderRow(agent.StatusReport{}, fmt.Errorf("no answer within %v", etcdLeaderCheckTimeout))
		}
	}
}

// etcdLeaderRow says where etcd's leadership is and what this node's
// placement (D43) makes of it, as `synha status` does (etcdLeaderLine),
// from the local agent's status or the error asking for it. It warns when
// the placement backs off, cannot place or failed to move, and never fails:
// it is skipped when the agent does not answer, so `auto check` exits as it
// would without it.
func etcdLeaderRow(rep agent.StatusReport, err error) checkRow {
	const name = "etcd leadership"
	switch {
	case err != nil:
		return checkRow{name, resSkip, fmt.Sprintf("the local agent does not answer (%v); `synha status` on the serving node shows "+
			"where etcd's leadership is kept", err)}
	case rep.Auto == nil || rep.Auto.EtcdLeader == nil:
		return checkRow{name, resSkip, "the local agent's status has no etcd leadership (not in automatic mode yet); `synha status` " +
			"on the serving node shows where it is kept"}
	}
	l := rep.Auto.EtcdLeader
	line := etcdLeaderLine(l)
	// The placement's states (agent.EtcdLeaderStatus.Placement).
	switch l.Placement {
	case "backing off":
		return checkRow{name, resWarn, line + `. It ends by itself (runbook "Steps: etcd")`}
	case "cannot place", "move failed":
		return checkRow{name, resWarn, line}
	}
	return checkRow{name, resOK, line}
}

// lapseRow says whether this node's leader lock lapsed while it stood still
// and is not resolved (D36), from the agent's state file, and warns when the
// agent does not watch the lock at all.
func lapseRow(cfg config.Config) checkRow {
	const name = "lock lapse"
	if !cfg.Auto.FencePostgres {
		return checkRow{name, resWarn, agent.FenceOffWarning}
	}
	l, err := agent.LapseFromStateFile(cfg)
	switch {
	case err != nil:
		return checkRow{name, resSkip, "the agent's state file is not readable here: " + err.Error()}
	case l == nil:
		return checkRow{name, resOK, "none: the agent watches this node's leader lock"}
	}
	msg := fmt.Sprintf("this node's leader lock ended at %s while the node stood still (noticed %s); the agent keeps its Postgres "+
		"container, and with it Patroni, stopped unless another node holds the lock, and claims nothing until it is resolved",
		l.LockEnded.UTC().Format(time.RFC3339), l.Noticed.UTC().Format(time.RFC3339))
	if l.Stale != "" {
		msg += "; since then " + l.Stale
	}
	return checkRow{name, resFail, msg + " (runbook \"A node frozen longer than the lock\")"}
}

// patroniChecks asks the local Patroni and, through its cluster view, the
// other data node's for their versions, compares the wal_keep_size in
// Patroni's dynamic configuration with this node's (walKeepCheck), and
// checks its check_timeline (checkTimelineRow).
func patroniChecks(ctx context.Context, cfg config.Config, s auto.Secrets, needPatroni bool) []checkRow {
	var rows []checkRow
	pc := &patroni.Client{BaseURL: cfg.PatroniURL(), Username: s.PatroniRESTUser, Password: s.PatroniRESTPassword}
	pctx, cancel := context.WithTimeout(ctx, patroniCheckTimeout)
	ps, err := pc.Status(pctx)
	cancel()
	switch {
	case err == nil:
		rows = append(rows, checkRow{"patroni", resOK, fmt.Sprintf("%s answers: role %s, state %s", pc.BaseURL, ps.Role, ps.State)})
	case needPatroni:
		why := fmt.Sprintf("%s: %v", pc.BaseURL, err)
		if l, _ := agent.LapseFromStateFile(cfg); l != nil {
			why += " (the agent keeps the Postgres container Patroni runs in stopped after a lapsed lock: see the row \"lock lapse\")"
		}
		return append(rows, checkRow{"patroni", resFail, why})
	default:
		return append(rows, checkRow{"patroni", resSkip, fmt.Sprintf("%s does not answer yet (%v); start the Patroni container, then run again with --patroni", pc.BaseURL, err)})
	}
	dc, dcErr := readDynamicConfig(ctx, pc)
	rows = append(rows, walKeepCheckWith(cfg, dc, dcErr), checkTimelineRow(dc, dcErr))

	cctx, cancel := context.WithTimeout(ctx, 2*patroniCheckTimeout)
	defer cancel()
	infos := map[string]patroni.Info{}
	if mine, err := pc.Info(cctx); err == nil {
		infos[cfg.NodeID] = mine
	}
	if cluster, err := pc.Cluster(cctx); err == nil {
		for _, m := range cluster.Members {
			if m.Name == cfg.NodeID || m.APIURL == "" {
				continue
			}
			base := strings.TrimSuffix(m.APIURL, "/patroni")
			if in, err := (&patroni.Client{BaseURL: base}).Info(cctx); err == nil {
				infos[m.Name] = in
			}
		}
	}
	if len(infos) < 2 {
		return append(rows, checkRow{"patroni versions", resSkip, "the other data node's Patroni is not reachable or not a member yet"})
	}
	pv, majors, minors := map[string][]string{}, map[int64][]string{}, map[string][]string{}
	var noPostgres []string
	for name, in := range infos {
		pv[in.PatroniVersion] = append(pv[in.PatroniVersion], name)
		if in.ServerVersion > 0 {
			majors[in.ServerVersion/10000] = append(majors[in.ServerVersion/10000], name)
			minors[in.PostgresVersion()] = append(minors[in.PostgresVersion()], name)
		} else {
			noPostgres = append(noPostgres, name)
		}
	}
	slices.Sort(noPostgres)
	describe := func(m map[string][]string) string {
		var parts []string
		for v, names := range m {
			slices.Sort(names)
			parts = append(parts, v+" on "+strings.Join(names, ", "))
		}
		slices.Sort(parts)
		return strings.Join(parts, "; ")
	}
	switch {
	case len(majors) > 1:
		rows = append(rows, checkRow{"postgres versions", resFail, "different Postgres major versions: " + describe(minors) +
			"; streaming replication needs the same major version"})
	case len(minors) > 1:
		rows = append(rows, checkRow{"postgres versions", resWarn, "different Postgres minor versions: " + describe(minors) + "; finish the rolling upgrade"})
	case len(noPostgres) > 0:
		// One version seen is not "the same version": the other was not read.
		rows = append(rows, checkRow{"postgres versions", resSkip, fmt.Sprintf("Patroni on %s reports no running Postgres, "+
			"so its version was not compared", strings.Join(noPostgres, ", "))})
	case len(minors) == 1:
		rows = append(rows, checkRow{"postgres versions", resOK, describe(minors)})
	}
	if len(pv) > 1 {
		rows = append(rows, checkRow{"patroni versions", resWarn, "different Patroni versions: " + describe(pv) + "; finish the rolling upgrade"})
	} else {
		rows = append(rows, checkRow{"patroni versions", resOK, describe(pv)})
	}
	return rows
}

// timelineRow shows timeline numbers (D45): the number promotions reserved,
// the leader's timeline, and whether every data node's Patroni reserves one.
func timelineRow(ctx context.Context, cfg config.Config, cl *etcdgw.Client, s auto.Secrets) checkRow {
	cctx, cancel := context.WithTimeout(ctx, etcdCheckTimeout+time.Second)
	kvs, _, err := cl.GetKeysAt(cctx, agent.TimelineCheckKeys(cfg)...)
	cancel()
	pc := &patroni.Client{BaseURL: cfg.PatroniURL(), Username: s.PatroniRESTUser, Password: s.PatroniRESTPassword}
	pctx, cancel := context.WithTimeout(ctx, patroniCheckTimeout)
	cluster, clErr := pc.Cluster(pctx)
	cancel()
	a := agent.TimelineCheck(cfg, kvs, err, cluster, clErr)
	res := resOK
	switch a.Level {
	case auto.TimelineWarn:
		res = resWarn
	case auto.TimelineProblem:
		res = resFail
	}
	return checkRow{"timelines", res, a.Message}
}

// postgresDiskRow looks at the local Postgres data volume (D37): free space,
// and whether the database's user can write a new block there.
func postgresDiskRow(ctx context.Context, cfg config.Config, s auto.Secrets) checkRow {
	const name = "postgres disk"
	d, state, err := agent.LocalPostgresDisk(ctx, cfg, s)
	switch {
	case state == agent.LocalPostgresNoEngine:
		return checkRow{name, resSkip, "no container engine reachable from here"}
	case err != nil:
		return checkRow{name, resWarn, "could not look at the data volume: " + err.Error()}
	case state != agent.LocalPostgresRunning:
		return checkRow{name, resSkip, "the local Postgres container is " + state}
	}
	res, why := agent.DiskRow(d)
	switch res {
	case "fail":
		return checkRow{name, resFail, why + "; free space before anything else (runbook \"Disk full on the leader\")"}
	case "warn":
		return checkRow{name, resWarn, why}
	}
	return checkRow{name, resOK, why}
}

// postgresChecks inspects the local Postgres: the roles Patroni uses, md5
// passwords and replication slots; on a node still in manual mode also what
// adoption would carry over.
func postgresChecks(ctx context.Context, cfg config.Config, s auto.Secrets, manual bool) []checkRow {
	pctx, cancel := context.WithTimeout(ctx, postgresCheckTimeout)
	defer cancel()
	disk := postgresDiskRow(pctx, cfg, s)
	in, state, err := agent.InspectLocalPostgres(pctx, cfg, s)
	switch {
	case state == agent.LocalPostgresNoEngine:
		return []checkRow{{"postgres roles", resSkip, "no container engine reachable from here, so the local Postgres was not inspected"}}
	case err != nil:
		return []checkRow{disk, {"postgres roles", resWarn, "could not inspect the local Postgres: " + err.Error()}}
	case state != agent.LocalPostgresRunning:
		return []checkRow{{"postgres roles", resSkip, "the local Postgres container is " + state}}
	}
	rows := []checkRow{disk}
	roleRow := func(name, role string, rc postgres.RoleCheck, repl bool) {
		if p := rc.Problems(role, repl); len(p) > 0 {
			rows = append(rows, checkRow{name, resFail, strings.Join(p, "; ") + "; fix it on the primary (the README says how)"})
			return
		}
		rows = append(rows, checkRow{name, resOK, fmt.Sprintf("%s exists, can log in with the password in %s", role, auto.FileSecrets)})
	}
	roleRow("rewind role", s.RewindUser, in.Rewind, false)
	roleRow("replication role", cfg.Postgres.ReplicationUser, in.Replication, true)
	if len(in.MD5Roles) > 0 {
		rows = append(rows, checkRow{"md5 passwords", resFail, fmt.Sprintf("%s can log in only with md5 hashes, which Patroni's pg_hba.conf "+
			"(scram-sha-256) refuses; set their passwords again with password_encryption = 'scram-sha-256'", strings.Join(in.MD5Roles, ", "))})
	} else {
		rows = append(rows, checkRow{"md5 passwords", resOK, "no role that can log in has an md5 password"})
	}
	rows = append(rows, slotRows(cfg, in.Slots)...)
	if manual && !in.InRecovery {
		carry, overridden := auto.Carry(cfg, in.Settings)
		var parts []string
		for _, k := range auto.CarriedParameters {
			if v, ok := carry[k]; ok {
				parts = append(parts, k+"="+v)
			}
		}
		detail := "this is the manual-mode primary; `synha auto bootstrap adopt` will carry nothing over"
		if len(parts) > 0 {
			detail = "this is the manual-mode primary; `synha auto bootstrap adopt` will carry " + strings.Join(parts, ", ") + " into patroni.yml"
		}
		res := resOK
		if len(overridden) > 0 {
			res, detail = resWarn, detail+"; "+strings.Join(overridden, "; ")
		}
		rows = append(rows, checkRow{"migration", res, detail})
	}
	return rows
}

// slotIssue is one finding about a replication slot.
type slotIssue struct {
	fail bool
	text string
}

// assessSlots flags slots that were invalidated, are about to be, or hold a
// lot of WAL. maxKeep is replication.max_slot_wal_keep_size.
func assessSlots(slots []postgres.Slot, maxKeep string) []slotIssue {
	limit, limited := parseSize(maxKeep)
	var out []slotIssue
	for _, sl := range slots {
		switch {
		case sl.WALStatus == "lost":
			out = append(out, slotIssue{true, fmt.Sprintf("slot %s was invalidated (wal_status lost): the standby that used it cannot catch up "+
				"and has to be reinitialised (README: \"A replica cannot catch up\")", sl.Name)})
		case sl.WALStatus == "unreserved":
			out = append(out, slotIssue{false, fmt.Sprintf("slot %s holds %s and is about to lose WAL its standby needs (wal_status unreserved)",
				sl.Name, bytesText(sl.RetainedBytes))})
		case limited && limit > 0 && sl.RetainedBytes > limit/2:
			out = append(out, slotIssue{false, fmt.Sprintf("slot %s holds %s, more than half of max_slot_wal_keep_size (%s)", sl.Name,
				bytesText(sl.RetainedBytes), maxKeep)})
		case !sl.Active && sl.RetainedBytes > slotRetainWarn:
			out = append(out, slotIssue{false, fmt.Sprintf("slot %s is not in use and holds %s", sl.Name, bytesText(sl.RetainedBytes))})
		}
	}
	return out
}

func slotRows(cfg config.Config, slots []postgres.Slot) []checkRow {
	issues := assessSlots(slots, cfg.Replication.MaxSlotWALKeepSize)
	if len(issues) == 0 {
		return []checkRow{{"replication slots", resOK, fmt.Sprintf("%d slot(s), none invalidated or holding much WAL", len(slots))}}
	}
	var rows []checkRow
	for _, is := range issues {
		res := resWarn
		if is.fail {
			res = resFail
		}
		rows = append(rows, checkRow{"replication slots", res, is.text})
	}
	return rows
}

var reSize = regexp.MustCompile(`^\s*(-?\d+)\s*(B|kB|MB|GB|TB)?\s*$`)

// parseSize reads a Postgres size such as "8GB". limited is false for -1
// (no limit) or an unreadable value.
func parseSize(s string) (n int64, limited bool) {
	m := reSize.FindStringSubmatch(s)
	if m == nil {
		return 0, false
	}
	v, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil || v < 0 {
		return 0, false
	}
	mult := map[string]int64{"": 1 << 20, "B": 1, "kB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30, "TB": 1 << 40}[m[2]]
	return v * mult, true
}

func bytesText(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// etcdReadRow times a linearizable read through each member, as the agent
// reads the leader record and Patroni's lock, on a connection already made,
// against the agent's read budget (config.StoreReadBudget; design.md, D35).
// The agent asks the members in turn and takes the first answer, so the
// fastest member counts: no member within the budget fails the check, and
// the fastest at half the budget or more warns, since the lease then rides
// on a link that a little more latency or loss stops.
func etcdReadRow(ctx context.Context, cfg config.Config, client func(ep string, timeout time.Duration) *etcdgw.Client) checkRow {
	budget := cfg.StoreReadBudget()
	eps := cfg.EtcdEndpoints()
	took := make([]time.Duration, len(eps))
	errs := make([]error, len(eps))
	var wg sync.WaitGroup
	for i, ep := range eps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := client(ep, 2*budget)
			key := auto.PatroniLeaderKey(cfg.Auto.Cluster)
			read := func() (time.Duration, error) {
				rctx, cancel := context.WithTimeout(ctx, 2*budget)
				defer cancel()
				start := time.Now()
				_, err := cl.GetKeys(rctx, key)
				return time.Since(start), err
			}
			// The first read makes the connection, as the agent's did long ago.
			if _, err := read(); err != nil {
				errs[i] = err
				return
			}
			for range 2 {
				d, err := read()
				if err != nil {
					errs[i] = err
					return
				}
				took[i] = max(took[i], d)
			}
		}()
	}
	wg.Wait()
	var parts []string
	best := time.Duration(-1)
	for i, ep := range eps {
		name := strings.TrimPrefix(ep, "https://")
		if errs[i] != nil {
			parts = append(parts, fmt.Sprintf("%s failed (%v)", name, errs[i]))
			continue
		}
		parts = append(parts, fmt.Sprintf("%s %s", name, took[i].Round(time.Millisecond)))
		if best < 0 || took[i] < best {
			best = took[i]
		}
	}
	detail := fmt.Sprintf("%s; the agent counts a read that takes %s as failed", strings.Join(parts, ", "), budget)
	switch {
	case best < 0 || best >= budget:
		return checkRow{"etcd read time", resFail, detail + ": no member answers within it, so the leader cannot renew its serving " +
			"lease. Check the links between the sites and etcd's health"}
	case 2*best >= budget:
		return checkRow{"etcd read time", resWarn, detail + ": the fastest member takes half of that or more. A little more latency " +
			"or loss on the link and Synapse stops (see \"Slow links\" in the README)"}
	}
	return checkRow{"etcd read time", resOK, detail}
}
