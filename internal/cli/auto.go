package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// These commands act on the node's files and on the peer API directly, not
// through the agent's control socket: the control routes belong to the
// agent, and the cluster material must exist before the agent can run in
// automatic mode. Run them inside the agent container (`compose exec`), where
// the configuration directory is mounted.

const enrollTimeout = 2 * time.Minute

// autoCommand is `synha auto`.
func (a *app) autoCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "auto",
		Short: "Set up and check automatic mode",
	}
	cmd.AddCommand(a.autoInitCommand(), a.autoJoinCommand(), a.autoCheckCommand())
	return cmd
}

// witnessCommand is `synha witness`.
func (a *app) witnessCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "witness",
		Short: "Set up the witness node of an automatic-mode cluster",
	}
	cmd.AddCommand(a.witnessInitCommand())
	return cmd
}

// loadAuto loads the configuration for a command that runs on a node of the
// given role. A data node may still have mode: manual, which is how a manual
// cluster is migrated (the running agent keeps its mode until it is
// restarted): the configuration is then checked as if the mode were auto.
func (a *app) loadAuto(wantRole string) (config.Config, config.Member, error) {
	cfg, err := config.Load(a.configPath)
	if err != nil {
		return cfg, config.Member{}, err
	}
	if wantRole == config.RoleData && cfg.Mode == config.ModeManual {
		cfg.Mode = config.ModeAuto
		if err := cfg.Validate(); err != nil {
			return cfg, config.Member{}, fmt.Errorf("%s is not complete for automatic mode: %w", a.configPath, err)
		}
	}
	self, _ := cfg.Self()
	want := config.ModeAuto
	if wantRole == config.RoleWitness {
		want = config.ModeWitness
	}
	switch {
	case cfg.Mode != want:
		return cfg, self, fmt.Errorf("mode is %q in %s; this command needs mode: %s", cfg.Mode, a.configPath, want)
	case self.Role != wantRole:
		return cfg, self, fmt.Errorf("auto.members lists %s as %s; this command runs on a %s node", cfg.NodeID, self.Role, wantRole)
	}
	return cfg, self, nil
}

func (a *app) autoInitCommand() *cobra.Command {
	var force bool
	var hosts []string
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Create the cluster material on the first data node",
		Long: "Run on the first data node, in the agent container. Creates the cluster CA, this node's certificate, " +
			"the Patroni and replication passwords, the etcd environment file and patroni.yml in auto.dir, and the " +
			"cluster token if there is none. An existing replication password is kept. It refuses to run when " +
			"material exists; --force starts over, which makes every enrolled member's certificate useless.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, self, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			opts := []auto.InitOption{auto.WithExtraHosts(hosts...)}
			if force {
				opts = append(opts, auto.WithForce())
			}
			if err := auto.Init(cfg, time.Now(), opts...); err != nil {
				return err
			}
			token, created, err := auto.EnsureClusterToken(cfg.ClusterTokenFile)
			if err != nil {
				return fmt.Errorf("cluster token: %w", err)
			}
			out := &printer{w: cmd.OutOrStdout()}
			roleNote := a.rewindRoleNote(cmd, cfg)
			// File sync refuses to push from a root without its sentinel, and
			// in manual mode `synha init` creates it on the first node. Here
			// this command is the only setup step the first node has.
			var warnings []string
			if err := agent.NewFileCredentials(cfg).EnsureSentinel(); err != nil {
				warnings = append(warnings, "sync sentinel not created, so this node cannot push files to the other data node: "+err.Error())
			}
			out.f("Created the cluster material for %s in %s:\n", self.NodeID, cfg.Auto.Dir)
			for _, f := range []string{auto.FileCACert + " and " + auto.FileCAKey + " (the key stays on this node)",
				auto.FileCert + " and " + auto.FileKey, auto.FileSecrets, auto.FileEtcdEnv,
				auto.DirPatroni + "/" + auto.FilePatroniConfig, auto.DirPatroni + "/" + auto.DirPatroniTLS + "/"} {
				out.f("  %s\n", f)
			}
			out.f("%s", roleNote)
			out.warnings(warnings)
			if created {
				out.f("Created the cluster token in %s.\n", cfg.ClusterTokenFile)
			}
			advertise := cfg.Listen.Advertise
			if advertise == "" {
				advertise = "<this node's address>:7480"
			}
			var second, witness config.Member
			for _, m := range cfg.Auto.Members {
				switch {
				case m.Role == config.RoleWitness:
					witness = m
				case m.NodeID != cfg.NodeID:
					second = m
				}
			}
			out.f("\nCluster token (keep it secret): %s\n", token)
			out.f("\nNext:\n")
			out.f("  1. Restart the synha container here so the agent reads the token and the material.\n")
			out.f("  2. Start the etcd container here.\n")
			out.f("  3. On %s, with the same auto.members in its configuration and its agent running, run:\n"+
				"       synha auto join --peer %s --token <token>\n", second.NodeID, advertise)
			out.f("  4. On %s, run:\n       synha witness init --peer %s --token <token>\n", witness.NodeID, advertise)
			out.f("  5. Run `synha auto check` on every node, then start the Patroni containers, this node first.\n")
			return out.err
		},
	}
	cmd.Flags().BoolVar(&force, "force", false, "replace existing cluster material, including the CA (every member must then be enrolled again)")
	cmd.Flags().StringSliceVar(&hosts, "host", nil, "another name this node's certificate must cover, such as a container name (repeatable)")
	return cmd
}

func (a *app) autoJoinCommand() *cobra.Command {
	var peer, token string
	cmd := &cobra.Command{
		Use:   "join",
		Short: "Enroll the second data node with the first",
		Long: "Run on the second data node, in the agent container. Presents the cluster token to the first node, " +
			"which checks that this node is listed in auto.members and returns this node's certificate and the " +
			"cluster secrets. Also registers the first node for file sync, as `synha join` does in manual mode. " +
			"Nothing changes if the first node rejects the token.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			return a.enroll(cmd, cfg, peer, token)
		},
	}
	cmd.Flags().StringVar(&peer, "peer", "", "the first data node's peer API address, host:port")
	cmd.Flags().StringVar(&token, "token", "", "the cluster token printed by `auto init`, or @file to read it from a file")
	return cmd
}

// rewindRoleNote creates the rewind role in a running primary Postgres and
// says what happened. Patroni creates roles only when it runs initdb, so a
// database that exists already needs the role before Patroni starts.
func (a *app) rewindRoleNote(cmd *cobra.Command, cfg config.Config) string {
	secrets, err := auto.LoadSecrets(cfg.Auto.Dir)
	if err != nil {
		return ""
	}
	rctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
	defer cancel()
	done, why, rerr := agent.EnsureRewindRole(rctx, cfg, secrets)
	switch {
	case rerr != nil:
		return fmt.Sprintf("warning: %v; create the %s role on the primary before you start Patroni on existing data (see the README)\n", rerr, secrets.RewindUser)
	case done:
		return fmt.Sprintf("Created the %s role in the running Postgres.\n", secrets.RewindUser)
	}
	return fmt.Sprintf("Did not create the %s role: %s. On a new cluster Patroni creates it. When you move a running primary to Patroni, run this command while it runs.\n", secrets.RewindUser, why)
}

// enroll runs the enrolment shared by `auto join` and `witness init`.
func (a *app) enroll(cmd *cobra.Command, cfg config.Config, peer, token string) error {
	tok, err := readToken(token)
	if err != nil {
		return err
	}
	if peer == "" {
		peer = cfg.Peer.Address
	}
	if peer == "" {
		return errors.New("--peer is required (or set peer.address in the configuration)")
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), enrollTimeout)
	defer cancel()
	res, err := agent.EnrollWithPeer(ctx, cfg, peer, tok)
	if err != nil {
		return err
	}
	out := &printer{w: cmd.OutOrStdout()}
	if res.Role == config.RoleData {
		out.f("%s", a.rewindRoleNote(cmd, cfg))
	}
	out.f("Enrolled %s as the %s of the cluster, with material from %s, in %s.\n", res.NodeID, res.Role, res.Issuer, cfg.Auto.Dir)
	out.warnings(res.Warnings)
	out.f("\nNext:\n  1. Restart the synha container here so the agent reads the token and the material.\n")
	out.f("  2. Start the etcd container here.\n  3. Run `synha auto check`.\n")
	return out.err
}

// --- witness ---------------------------------------------------------------------

const placementRule = "Placement rule: the witness must be in a different failure domain from both data nodes: " +
	"a different site, power feed, network and provider. One outage must never remove two of the three voters."

func (a *app) witnessInitCommand() *cobra.Command {
	var peer, token string
	var yes bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Enroll this node as the witness",
		Long: "Run on the witness, in the agent container. Checks that both data nodes answer, warns when this " +
			"node's address is close to a data node's, then presents the cluster token to the first data node and " +
			"installs the certificate it returns. The witness receives no database, media or secrets. " +
			"Nothing changes if a data node is unreachable or the token is rejected.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAuto(config.RoleWitness)
			if err != nil {
				return err
			}
			tok, err := readToken(token)
			if err != nil {
				return err
			}
			if peer == "" {
				peer = cfg.Peer.Address
			}
			if peer == "" {
				return errors.New("--peer is required (or set peer.address in the configuration)")
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("%s\n\n", placementRule)
			if out.err != nil {
				return out.err
			}
			if warn := placementWarning(cfg); warn != "" && !yes {
				in := cmd.InOrStdin()
				c := Confirmer{In: in, Out: cmd.ErrOrStderr(), Interactive: a.opts.interactive(in)}
				if err := c.Confirm(warn, "--yes"); err != nil {
					return err
				}
			}
			if err := probeDataNodes(cmd.Context(), cfg, peer, tok); err != nil {
				return err
			}
			return a.enroll(cmd, cfg, peer, tok)
		},
	}
	cmd.Flags().StringVar(&peer, "peer", "", "the first data node's peer API address, host:port")
	cmd.Flags().StringVar(&token, "token", "", "the cluster token printed by `auto init`, or @file to read it from a file")
	cmd.Flags().BoolVar(&yes, "yes", false, "continue although the witness is in the same /24 as a data node")
	return cmd
}

// cgnat is the carrier-grade NAT range that overlay networks such as
// Tailscale hand addresses from: an address there says nothing about where
// the machine is.
var cgnat = netip.MustParsePrefix("100.64.0.0/10")

// placementWarning returns a warning when the witness appears to share a
// network with a data node, or "". It stays silent when the addresses carry no
// information: all three in the CGNAT range, or names instead of addresses.
func placementWarning(cfg config.Config) string {
	w, ok := cfg.Witness()
	if !ok {
		return ""
	}
	wa, err := netip.ParseAddr(w.Address)
	if err != nil || !wa.Is4() {
		return ""
	}
	allCGNAT := cgnat.Contains(wa)
	var shared []string
	for _, m := range cfg.Auto.Members {
		if m.Role != config.RoleData {
			continue
		}
		da, err := netip.ParseAddr(m.Address)
		if err != nil || !da.Is4() {
			continue
		}
		allCGNAT = allCGNAT && cgnat.Contains(da)
		if p, _ := wa.Prefix(24); p.Contains(da) {
			shared = append(shared, fmt.Sprintf("%s (%s)", m.NodeID, m.Address))
		}
	}
	if allCGNAT || len(shared) == 0 {
		return ""
	}
	return fmt.Sprintf("The witness's address %s is in the same /24 network as %s. If they are in one place, a single outage "+
		"(a power cut, a router, a provider) could remove two of the three voters, and the cluster would stop. "+
		"Check that the witness really is in a different failure domain before you continue.",
		w.Address, strings.Join(shared, " and "))
}

// probeDataNodes asks both data nodes' peer APIs for their state. The first
// is at peer, the other at its member address and the port of listen.peer.
func probeDataNodes(ctx context.Context, cfg config.Config, peer, token string) error {
	port := "7480"
	if _, p, err := net.SplitHostPort(cfg.Listen.Peer); err == nil && p != "" {
		port = p
	}
	targets := []string{peer}
	for _, m := range cfg.Auto.Members {
		if m.Role != config.RoleData {
			continue
		}
		addr := net.JoinHostPort(m.Address, port)
		if !sameHost(peer, m.Address) {
			targets = append(targets, addr)
		}
	}
	for _, t := range targets {
		cctx, cancel := context.WithTimeout(ctx, cfg.Peer.Timeout)
		_, err := api.NewPeerClient(t, token, cfg.Peer.Timeout).State(cctx)
		cancel()
		if err != nil {
			var he *api.Error
			if errors.As(err, &he) {
				return fmt.Errorf("the data node at %s answered: %s; nothing was changed", t, he.Message)
			}
			return fmt.Errorf("cannot reach the data node at %s: %w; the witness must reach both data nodes; nothing was changed", t, err)
		}
	}
	return nil
}

func sameHost(peer, host string) bool {
	h := peer
	if i := strings.Index(h, "://"); i >= 0 {
		h = h[i+3:]
	}
	if hh, _, err := net.SplitHostPort(h); err == nil {
		h = hh
	}
	return h == host
}

// --- check -----------------------------------------------------------------------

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
		Long: "Checks the configuration, the cluster material and its certificates (valid for at least 30 days, " +
			"issued for this node), every member's etcd over mutual TLS and whether etcd has quorum, and on a " +
			"data node Patroni's REST API. Prints a table and exits with status 1 when something that a later " +
			"step depends on is missing. Patroni is only required with --patroni, because before the Patroni " +
			"container is started it cannot answer. Nothing is changed.",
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

// patroniCheckTimeout bounds the wait for Patroni's REST API; a variable for tests.
var patroniCheckTimeout = 5 * time.Second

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
	if cfg.Mode == config.ModeManual {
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

	broken := false
	for _, f := range auto.CheckMaterial(cfg, time.Now()) {
		res := resOK
		if !f.OK {
			res, broken = resFail, true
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

	cctx, cancel := context.WithTimeout(ctx, etcdCheckTimeout+time.Second)
	st := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, etcdCheckTimeout).Status(cctx)
	cancel()
	q := etcdgw.Summarise(st)
	for _, s := range st {
		name := "etcd " + strings.TrimPrefix(s.Endpoint, "https://")
		switch {
		case s.Reachable:
			add(name, resOK, "member %s, etcd %s, leader %s", s.MemberID, s.Version, s.LeaderID)
		case q.HasQuorum:
			add(name, resWarn, "not reachable: %s; the cluster works but cannot lose another member", s.Err)
		default:
			add(name, resFail, "not reachable: %s", s.Err)
		}
	}
	switch {
	case !q.HasQuorum:
		add("etcd quorum", resFail, "%d of %d members agree on a leader; a majority (%d) is needed. Start etcd on every member.", q.Healthy, q.Total, q.Total/2+1)
	case q.Tolerates < 1:
		add("etcd quorum", resWarn, "%d of %d members; the cluster cannot lose another member", q.Healthy, q.Total)
	default:
		add("etcd quorum", resOK, "%d of %d members; can lose %d more", q.Healthy, q.Total, q.Tolerates)
	}

	if self.Role == config.RoleData {
		pc := &patroni.Client{BaseURL: cfg.PatroniURL(), Username: rt.Secrets.PatroniRESTUser, Password: rt.Secrets.PatroniRESTPassword}
		pctx, cancel := context.WithTimeout(ctx, patroniCheckTimeout)
		ps, err := pc.Status(pctx)
		cancel()
		switch {
		case err == nil:
			add("patroni", resOK, "%s answers: role %s, state %s", pc.BaseURL, ps.Role, ps.State)
		case needPatroni:
			add("patroni", resFail, "%s: %v", pc.BaseURL, err)
		default:
			add("patroni", resSkip, "%s does not answer yet (%v); start the Patroni container, then run again with --patroni", pc.BaseURL, err)
		}
		add("rewind role", resSkip, "not verified by this command: Patroni creates it only on a new database; on existing data `auto init` creates it on the running leader")
	}
	return rows
}
