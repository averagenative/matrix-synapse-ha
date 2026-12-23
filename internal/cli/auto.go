package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

// These commands act on the node's files, on etcd and on the peer API
// directly, not through the agent's control socket: the control routes
// belong to the agent, and the cluster material must exist before the agent
// can run in automatic mode. Run them inside the agent container
// (`compose exec`), where the configuration directory is mounted.

const enrollTimeout = 2 * time.Minute

// autoCommand is `synha auto`.
func (a *app) autoCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "auto",
		Short: "Set up, check and repair automatic mode",
	}
	cmd.AddCommand(a.autoInitCommand(), a.autoJoinCommand(), a.autoCheckCommand(), a.autoAllowEnrollCommand(),
		a.autoBootstrapCommand(), a.autoFinishMigrationCommand(), a.autoRenderCommand(), a.autoRenewCommand(),
		a.autoMemberCommand(), a.autoEnsureRolesCommand(), a.autoAcceptStoreCommand())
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

// loadAutoAny loads the configuration on any member: a data node (also one
// still in manual mode) or the witness.
func (a *app) loadAutoAny() (config.Config, config.Member, error) {
	cfg, err := config.Load(a.configPath)
	if err != nil {
		return cfg, config.Member{}, err
	}
	if cfg.Mode == config.ModeWitness {
		return a.loadAuto(config.RoleWitness)
	}
	return a.loadAuto(config.RoleData)
}

// etcdClient returns a client for every member's etcd with this node's
// material.
func etcdClient(cfg config.Config, timeout time.Duration) (*etcdgw.Client, error) {
	rt, err := auto.LoadRuntime(cfg.Auto.Dir)
	if err != nil {
		return nil, err
	}
	return etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, timeout), nil
}

// --- init ----------------------------------------------------------------------

func (a *app) autoInitCommand() *cobra.Command {
	var force, newSecrets, patroniStopped bool
	var hosts []string
	var tokenTTL time.Duration
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Create the cluster material on the first data node",
		Long: "Run on the first data node, in the agent container. Creates the cluster CA, this node's certificate, " +
			"the Patroni and replication passwords, the etcd files and patroni.yml in auto.dir, the cluster token if " +
			"there is none, and one join token for each other member. Prints the CA pin and the exact command each " +
			"other member runs. An existing replication password is kept. It refuses to run when material exists. " +
			"--force starts over: a new CA, so every member must enroll again and every etcd data directory must be " +
			"empty; it refuses while etcd still answers, and keeps the passwords unless --new-secrets is given.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, self, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			if newSecrets && !force {
				return errors.New("--new-secrets only makes sense with --force")
			}
			gateWarning, err := refuseUngatedSynapse(cmd.Context(), cfg, "`synha auto init`")
			if err != nil {
				return err
			}
			if force {
				if err := refuseWhileEtcdAnswers(cmd.Context(), cfg); err != nil {
					return err
				}
				pctx, cancel := context.WithTimeout(cmd.Context(), time.Minute)
				err := refuseWhilePatroniRuns(pctx, cfg, "a forced init, which starts etcd over,", patroniStopped)
				cancel()
				if err != nil {
					return err
				}
			}
			opts := []auto.InitOption{auto.WithExtraHosts(hosts...)}
			if force {
				opts = append(opts, auto.WithForce())
			}
			if newSecrets {
				opts = append(opts, auto.WithNewSecrets())
			}
			now := time.Now()
			if err := auto.Init(cfg, now, opts...); err != nil {
				return err
			}
			_, created, err := auto.EnsureClusterToken(cfg.ClusterTokenFile)
			if err != nil {
				return fmt.Errorf("cluster token: %w", err)
			}
			out := &printer{w: cmd.OutOrStdout()}
			roleNote, situation := a.rewindRoleNote(cmd, cfg)
			// File sync refuses to push from a root without its sentinel, and
			// in manual mode `synha init` creates it on the first node. Here
			// this command is the only setup step the first node has.
			var warnings []string
			if gateWarning != "" {
				warnings = append(warnings, gateWarning)
			}
			if err := agent.NewFileCredentials(cfg).EnsureSentinel(); err != nil {
				warnings = append(warnings, "sync sentinel not created, so this node cannot push files to the other data node: "+err.Error())
			}
			out.f("Created the cluster material for %s in %s:\n", self.NodeID, cfg.Auto.Dir)
			for _, f := range []string{auto.FileCACert + " and " + auto.FileCAKey + " (the key stays on this node: back it up, see the README)",
				auto.FileCert + " and " + auto.FileKey, auto.FileSecrets, auto.FileEtcdState + " and " + auto.FileEtcdEnv, auto.DirEtcd + "/",
				auto.DirPatroni + "/" + auto.FilePatroniConfig, auto.DirPatroni + "/" + auto.DirPatroniTLS + "/"} {
				out.f("  %s\n", f)
			}
			if force && !newSecrets {
				out.f("The passwords in %s were kept.\n", auto.FileSecrets)
			}
			raiseAutoDir(out, cfg)
			out.f("%s", roleNote)
			out.warnings(warnings)
			if created {
				out.f("Created the cluster token in %s.\n", cfg.ClusterTokenFile)
			}
			if err := a.printJoinCommands(out, cfg, nil, tokenTTL, now); err != nil {
				return err
			}
			printInitNext(out, cfg, situation)
			return out.err
		},
	}
	cmd.Flags().BoolVar(&force, "force", false, "start the cluster over: a new CA and etcd cluster (every member enrolls again, every etcd data directory must be empty)")
	cmd.Flags().BoolVar(&newSecrets, "new-secrets", false, "with --force, also generate new Patroni REST and rewind passwords")
	cmd.Flags().BoolVar(&patroniStopped, "patroni-stopped", false, "with --force: you checked that this node's Patroni container is stopped (only used when the engine cannot be asked)")
	cmd.Flags().StringSliceVar(&hosts, "host", nil, "another name this node's certificate must cover, such as a container name (repeatable)")
	cmd.Flags().DurationVar(&tokenTTL, "token-ttl", auto.DefaultJoinTokenTTL, "how long the join tokens stay valid")
	return cmd
}

// refuseWhileEtcdAnswers stops a forced init while any member's etcd answers
// with the current material: the cluster is running, and a new CA would cut
// every member off from it.
func refuseWhileEtcdAnswers(ctx context.Context, cfg config.Config) error {
	cl, err := etcdClient(cfg, etcdCheckTimeout)
	if err != nil {
		return nil // nothing usable to check with: the material is broken or absent
	}
	cctx, cancel := context.WithTimeout(ctx, etcdCheckTimeout+time.Second)
	defer cancel()
	var alive []string
	for _, s := range cl.StatusDetails(cctx) {
		if s.Reachable {
			alive = append(alive, strings.TrimPrefix(s.Endpoint, "https://"))
		}
	}
	if len(alive) > 0 {
		return fmt.Errorf("etcd still answers at %s with the current material: the cluster is running. "+
			"--force would replace its CA and cut every member off. To start over, follow \"Start over\" in the README: "+
			"stop Patroni and etcd on all three nodes and remove all three etcd volumes first; nothing was changed",
			strings.Join(alive, ", "))
	}
	return nil
}

// Situations of the node that runs `auto init`, from its Postgres.
const (
	situationNew     = "new"     // no Postgres container: a new cluster
	situationStandby = "standby" // a running replica: the standby of a manual cluster
	situationPrimary = "primary" // a running primary: the leader of a manual cluster
	situationUnknown = "unknown"
)

// printJoinCommands mints a join token for each member in only (every other
// member when nil) and prints the command that member runs.
func (a *app) printJoinCommands(out *printer, cfg config.Config, only []string, ttl time.Duration, now time.Time) error {
	caPEM, err := os.ReadFile(auto.Path(cfg.Auto.Dir, auto.FileCACert))
	if err != nil {
		return err
	}
	pin, err := pki.CAPin(caPEM)
	if err != nil {
		return err
	}
	for _, id := range only {
		switch m, ok := memberOf(cfg, id); {
		case !ok:
			return fmt.Errorf("%s is not listed in auto.members", id)
		case m.NodeID == cfg.NodeID:
			return fmt.Errorf("%s is this node, the issuing node, which needs no enrolment", id)
		}
	}
	advertise := orDefaultStr(cfg.Listen.Advertise, "<this node's address>:7480")
	out.f("\nCA pin, which every joining node checks this node against: %s\n", pin)
	var lines []string
	var expires time.Time
	for _, m := range cfg.Auto.Members {
		if m.NodeID == cfg.NodeID || (only != nil && !contains(only, m.NodeID)) {
			continue
		}
		tok, exp, err := auto.MintJoinToken(cfg, m.NodeID, ttl, now)
		if err != nil {
			return err
		}
		expires = exp
		verb := "auto join"
		if m.Role == config.RoleWitness {
			verb = "witness init"
		}
		lines = append(lines, fmt.Sprintf("  %s: synha %s --peer %s --token %s --ca-hash %s\n", m.NodeID, verb, advertise, tok, pin))
	}
	out.f("Join commands. Each token works once, only for its node, until %s:\n", expires.UTC().Format("2006-01-02 15:04 MST"))
	for _, l := range lines {
		out.f("%s", l)
	}
	out.f("Treat a token like a password until it is used. To pass it as a file instead, write it to a file " +
		"in the joining node's config directory and give --token @/etc/synha/<file>.\n")
	return nil
}

func printInitNext(out *printer, cfg config.Config, situation string) {
	var other, witness config.Member
	for _, m := range cfg.Auto.Members {
		switch {
		case m.Role == config.RoleWitness:
			witness = m
		case m.NodeID != cfg.NodeID:
			other = m
		}
	}
	common := func(n int) int {
		out.f("  %d. Restart the synha container here so the agent reads the material, then start the etcd container here.\n", n)
		out.f("  %d. On %s, run its join command above, restart its synha container and start its etcd.\n", n+1, other.NodeID)
		out.f("  %d. On %s, run its join command above, restart its synha container and start its etcd.\n", n+2, witness.NodeID)
		out.f("  %d. Run `synha auto check` on all three nodes until etcd reports 3 of 3 members and nothing fails.\n", n+3)
		return n + 4
	}
	switch situation {
	case situationStandby:
		out.f("\nNext: this node's Postgres is a replica, so this is the standby (S) of a manual-mode cluster that moves "+
			"to automatic mode, and %s is the leader (L). Follow \"Moving a manual-mode cluster\" in the README. "+
			"Do NOT convert this node's Postgres first: L goes first.\n", other.NodeID)
		n := common(1)
		out.f("  %d. On %s: `synha auto bootstrap adopt` (it checks L's database and designates L), then convert L (README step 4).\n", n, other.NodeID)
		out.f("  %d. Then convert this node (README step 5). Its Patroni waits until L has registered the cluster in etcd; "+
			"it cannot start first.\n", n+1)
	case situationPrimary:
		out.f("\nNext: this node's Postgres is a running primary, so this is the leader (L) of a manual-mode cluster that moves " +
			"to automatic mode. Follow \"Moving a manual-mode cluster\" in the README.\n")
		n := common(1)
		out.f("  %d. Here: `synha auto bootstrap adopt`, then convert this node first (README step 4), then %s.\n", n, other.NodeID)
	default:
		out.f("\nNext (a new cluster; see \"Bring up a new cluster\" in the README):\n")
		n := common(1)
		out.f("  %d. Here: `synha auto bootstrap new`, then start the Patroni container here and create the database (README).\n", n)
		out.f("  %d. Only then start the Patroni container on %s. It waits until this node has created the cluster.\n", n+1, other.NodeID)
	}
}

// rewindRoleNote creates the rewind role in a running primary Postgres and
// says what happened, and what the node's Postgres tells about the
// situation. Patroni creates roles only when it runs initdb, so a database
// that exists already needs the role before Patroni starts.
func (a *app) rewindRoleNote(cmd *cobra.Command, cfg config.Config) (string, string) {
	secrets, err := auto.LoadSecrets(cfg.Auto.Dir)
	if err != nil {
		return "", situationUnknown
	}
	rctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
	defer cancel()
	done, why, rerr := agent.EnsureRewindRole(rctx, cfg, secrets)
	switch {
	case rerr != nil:
		return fmt.Sprintf("warning: %v; create the %s role on the primary before you start Patroni on existing data (see the README)\n", rerr, secrets.RewindUser), situationUnknown
	case done:
		return fmt.Sprintf("Created the %s role in the running Postgres, with only the grants pg_rewind needs.\n", secrets.RewindUser), situationPrimary
	case why == agent.ReasonReplica:
		return fmt.Sprintf("Did not create the %s role: %s. The leader creates it when it enrolls.\n", secrets.RewindUser, why), situationStandby
	case strings.Contains(why, "does not exist"):
		return fmt.Sprintf("Did not create the %s role: %s. On a new cluster Patroni creates it.\n", secrets.RewindUser, why), situationNew
	}
	return fmt.Sprintf("Did not create the %s role: %s. On a new cluster Patroni creates it. When you move a running primary "+
		"to Patroni, run `synha auto join` (or this command) while it runs.\n", secrets.RewindUser, why), situationUnknown
}

// --- join ----------------------------------------------------------------------

func (a *app) autoJoinCommand() *cobra.Command {
	var peer, token, pin string
	cmd := &cobra.Command{
		Use:   "join",
		Short: "Enroll the second data node with the first",
		Long: "Run on the second data node, in the agent container, with the command `synha auto init` printed. It " +
			"connects to the issuing node over TLS and checks its certificate against the CA pin (--ca-hash) before " +
			"it sends the one-time join token, compares the cluster settings, and installs this node's certificate, " +
			"the cluster secrets and the cluster token. Also registers the first node for file sync, as `synha join` " +
			"does in manual mode, and, when this node's Postgres runs as a primary, creates the rewind role in it. " +
			"Nothing changes if the issuing node refuses.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			gateWarning, err := refuseUngatedSynapse(cmd.Context(), cfg, "`synha auto join`")
			if err != nil {
				return err
			}
			if gateWarning != "" {
				_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "warning: "+gateWarning)
			}
			return a.enroll(cmd, cfg, peer, token, pin)
		},
	}
	enrolFlags(cmd, &peer, &token, &pin)
	return cmd
}

func enrolFlags(cmd *cobra.Command, peer, token, pin *string) {
	cmd.Flags().StringVar(peer, "peer", "", "the issuing node's peer API address, host:port")
	cmd.Flags().StringVar(token, "token", "", "this node's join token from `synha auto init` or `synha auto allow-enroll`, or @file to read it from a file")
	cmd.Flags().StringVar(pin, "ca-hash", "", "the CA pin from `synha auto init` (sha256:...)")
}

// raiseAutoDir gives an auto.dir that an older synha created with 0700 the
// mode compose needs (auto.RaiseAutoDirMode, design D47) and says so. A
// failure only warns: the command's own work is done.
func raiseAutoDir(out *printer, cfg config.Config) bool {
	raised, err := auto.RaiseAutoDirMode(cfg.Auto.Dir)
	switch {
	case err != nil:
		out.warnings([]string{fmt.Sprintf("the mode of %s was not changed to %04o: %v; compose run by a user who does not own it "+
			"cannot read etcd.env there (README, Docker)", cfg.Auto.Dir, auto.AutoDirMode, err)})
	case raised:
		out.f("Changed the mode of %s from 0700 to %04o, so that compose, run by a user who does not own it (on Docker the "+
			"agent writes it as root), can read etcd.env; the keys and passwords in it stay 0600.\n", cfg.Auto.Dir, auto.AutoDirMode)
	}
	return raised
}

// enroll runs the enrolment shared by `auto join` and `witness init`.
func (a *app) enroll(cmd *cobra.Command, cfg config.Config, peer, token, pin string) error {
	tok, err := readToken(token)
	if err != nil {
		return err
	}
	if pin == "" {
		return errors.New("--ca-hash is required: it is how this node knows it talks to the issuing node; `synha auto init` printed it")
	}
	if peer == "" {
		peer = cfg.Peer.Address
	}
	if peer == "" {
		return errors.New("--peer is required (or set peer.address in the configuration)")
	}
	ctx, cancel := context.WithTimeout(cmd.Context(), enrollTimeout)
	defer cancel()
	res, err := agent.EnrollWithPeer(ctx, cfg, peer, pin, tok)
	if err != nil {
		return err
	}
	out := &printer{w: cmd.OutOrStdout()}
	situation := situationUnknown
	if res.Role == config.RoleData {
		var note string
		note, situation = a.rewindRoleNote(cmd, cfg)
		out.f("%s", note)
	}
	out.f("Enrolled %s as the %s of the cluster, with material from %s, in %s.\n", res.NodeID, res.Role, res.Issuer, cfg.Auto.Dir)
	raiseAutoDir(out, cfg)
	for _, n := range res.Notes {
		out.f("%s\n", n)
	}
	out.warnings(res.Warnings)
	out.f("\nNext:\n  1. Restart the synha container here so the agent reads the material.\n")
	out.f("  2. Start the etcd container here.\n  3. Run `synha auto check`.\n")
	switch situation {
	case situationPrimary:
		out.f("  4. This node's Postgres is a running primary: it is the leader (L) that moves from manual mode. Keep its " +
			"manual agent running for now. When all three nodes pass `synha auto check`, run `synha auto bootstrap adopt` " +
			"here and then convert this node first (README step 4).\n")
	case situationStandby:
		out.f("  4. This node's Postgres is a replica: convert it only after the leader (README step 5).\n")
	}
	return out.err
}

// --- witness ---------------------------------------------------------------------

const placementRule = "Placement rule: the witness must be in a different failure domain from both data nodes: " +
	"a different site, power feed, network and provider. One outage must never remove two of the three voters."

func (a *app) witnessInitCommand() *cobra.Command {
	var peer, token, pin string
	var yes bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Enroll this node as the witness",
		Long: "Run on the witness, in the agent container, with the command `synha auto init` printed. Checks that " +
			"both data nodes answer, warns when this node's address is close to a data node's, then enrolls with the " +
			"issuing node over TLS, checking its certificate against the CA pin before it sends the one-time join " +
			"token. The witness receives only the CA certificate, its own certificate and key, and the etcd " +
			"settings: no database, media, passwords or cluster token. Nothing changes if a data node is " +
			"unreachable or the issuing node refuses.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAuto(config.RoleWitness)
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
			if pin == "" {
				return errors.New("--ca-hash is required: it is how this node knows it talks to the issuing node; `synha auto init` printed it")
			}
			if _, err := readToken(token); err != nil {
				return err
			}
			if err := probeDataNodes(cmd.Context(), cfg, peer); err != nil {
				return err
			}
			return a.enroll(cmd, cfg, peer, token, pin)
		},
	}
	enrolFlags(cmd, &peer, &token, &pin)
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

// probeDataNodes checks that both data nodes' agents answer on their peer API
// port: the first at peer, the other at its member address and the port of
// listen.peer. It sends no token (the witness has none): an answer of any
// kind, a refusal included, shows an agent listens.
func probeDataNodes(ctx context.Context, cfg config.Config, peer string) error {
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
		_, err := api.NewPeerClient(t, "", cfg.Peer.Timeout).State(cctx)
		cancel()
		var he *api.Error
		if err != nil && (!errors.As(err, &he) || he.Status != http.StatusUnauthorized) {
			if errors.As(err, &he) {
				return fmt.Errorf("the data node at %s answered unexpectedly: %s; nothing was changed", t, he.Message)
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

// --- allow-enroll ------------------------------------------------------------------

func (a *app) autoAllowEnrollCommand() *cobra.Command {
	var ttl time.Duration
	cmd := &cobra.Command{
		Use:   "allow-enroll NODE_ID",
		Short: "Let a member enroll again (issuing node only)",
		Long: "Run on the issuing node. Mints a new one-time join token for NODE_ID, replacing any unused one, and " +
			"prints the command that member runs. A member needs it to enroll again: to replace its machine, to " +
			"renew its certificate or after its files were lost. Its current certificate stays valid until it " +
			"expires; synha keeps no revocation list.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, _, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			if !auto.HasCAKey(cfg) {
				return fmt.Errorf("%s does not exist: run this on the issuing node, the one that ran `synha auto init`",
					auto.Path(cfg.Auto.Dir, auto.FileCAKey))
			}
			out := &printer{w: cmd.OutOrStdout()}
			if st, err := auto.LoadEnrolment(cfg.Auto.Dir); err == nil {
				if last, ok := st.LastEnrolment(args[0]); ok {
					out.f("%s enrolled last on %s (certificate %s). That certificate keeps working until it expires.\n",
						args[0], last.At.UTC().Format(time.RFC3339), last.Serial)
				}
			}
			if err := a.printJoinCommands(out, cfg, []string{args[0]}, ttl, time.Now()); err != nil {
				return err
			}
			return out.err
		},
	}
	cmd.Flags().DurationVar(&ttl, "ttl", time.Hour, "how long the join token stays valid")
	return cmd
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func orDefaultStr(v, def string) string {
	if v != "" {
		return v
	}
	return def
}
