package cli

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// `synha auto bootstrap` designates the one node whose Patroni may create
// the cluster in etcd. The Patroni image's start guard refuses everywhere
// else while etcd holds no cluster (see synha-guard.py in
// deploy/images/postgres-patroni).

func (a *app) autoBootstrapCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "bootstrap",
		Short: "Designate the node whose Patroni creates or adopts the cluster",
		Long: "While etcd holds no cluster, the Patroni image starts Patroni only on the node designated here, and only " +
			"with the data the designation expects. Every other node waits. `new` lets this node create an empty " +
			"database; `adopt` lets this node's running primary database become the cluster, after checking " +
			"everything Patroni needs from it. The designation is a key in etcd that expires, and it is irrelevant " +
			"once the cluster exists in etcd.",
	}
	cmd.AddCommand(a.bootstrapNewCommand(), a.bootstrapAdoptCommand(), a.bootstrapRestoreCommand(),
		a.bootstrapShowCommand(), a.bootstrapClearCommand())
	return cmd
}

// bootstrapState reads the initialize key and the designation.
type bootstrapState struct {
	initialized string // Patroni's initialize key, "" if absent
	initFound   bool
	initRev     int64 // mod revision of the initialize key, 0 if absent
	desig       *auto.Designation
	desigErr    error
	desigRev    int64 // mod revision of the designation, 0 if absent
}

func readBootstrapState(ctx context.Context, cfg config.Config, cl *etcdgw.Client) (bootstrapState, error) {
	var st bootstrapState
	v, rev, found, err := cl.Get(ctx, auto.InitializeKey(cfg.Auto.Cluster))
	if err != nil {
		return st, fmt.Errorf("read %s from etcd: %w", auto.InitializeKey(cfg.Auto.Cluster), err)
	}
	st.initialized, st.initFound, st.initRev = string(v), found, rev
	d, rev, found, err := cl.Get(ctx, auto.BootstrapKey(cfg.Auto.Cluster))
	if err != nil {
		return st, fmt.Errorf("read %s from etcd: %w", auto.BootstrapKey(cfg.Auto.Cluster), err)
	}
	if found {
		des, err := auto.ParseDesignation(d)
		st.desig, st.desigErr, st.desigRev = &des, err, rev
	}
	return st, nil
}

// requireQuorum fails unless etcd has quorum.
func requireQuorum(ctx context.Context, cl *etcdgw.Client) error {
	cctx, cancel := context.WithTimeout(ctx, etcdCheckTimeout+time.Second)
	defer cancel()
	q := etcdgw.Summarise(cl.Status(cctx))
	if !q.HasQuorum {
		return fmt.Errorf("etcd has no quorum (%d of %d members agree on a leader); start etcd on every member and run `synha auto check`", q.Healthy, q.Total)
	}
	return nil
}

// writeDesignation stores d unless the cluster exists already or another
// unexpired designation names another node.
func writeDesignation(ctx context.Context, cfg config.Config, cl *etcdgw.Client, d auto.Designation, now time.Time) error {
	st, err := readBootstrapState(ctx, cfg, cl)
	if err != nil {
		return err
	}
	if st.initFound {
		return fmt.Errorf("etcd already holds the cluster (%s = %q): there is nothing to create or adopt. A node joins it by "+
			"starting its Patroni container", auto.InitializeKey(cfg.Auto.Cluster), st.initialized)
	}
	key := auto.BootstrapKey(cfg.Auto.Cluster)
	if st.desig != nil && st.desigErr == nil && st.desig.Node != d.Node && !st.desig.Expired(now) {
		return fmt.Errorf("%s is designated already (%s, until %s); run `synha auto bootstrap clear` first if that is wrong",
			st.desig.Node, st.desig.Mode, st.desig.Expires)
	}
	// One transaction: the designation replaces exactly the one read above
	// (or none), and only while the cluster does not exist. Two runs on
	// different nodes cannot both succeed.
	ok, err := cl.PutIfModRevisions(ctx, key, d.Marshal(), map[string]int64{
		key: st.desigRev, auto.InitializeKey(cfg.Auto.Cluster): 0,
	})
	if err != nil {
		return fmt.Errorf("write the designation: %w", err)
	}
	if !ok {
		return errors.New("the cluster appeared in etcd, or another designation was written, while this command ran; run `synha auto bootstrap show`")
	}
	return nil
}

func (a *app) bootstrapNewCommand() *cobra.Command {
	var ttl time.Duration
	var otherDown bool
	cmd := &cobra.Command{
		Use:   "new",
		Short: "Let this node create a new, empty cluster",
		Long: "For a new cluster only. Designates this node: its Patroni may run initdb while etcd holds no cluster. " +
			"Its data directory must be empty; the Patroni image refuses otherwise. Start this node's Patroni " +
			"container within --for, create the Synapse database, and only then start the other data node's.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, self, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			if cfg.Mode != config.ModeAuto {
				return errors.New("mode is not auto in config.yaml; a new cluster runs in mode auto")
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), time.Minute)
			defer cancel()
			waiting, err := localPostgresAnswers(ctx, cfg)
			if err != nil {
				return err
			}
			other := askOtherDataNode(ctx, cfg)
			switch {
			case other.known && other.running:
				return fmt.Errorf("%s runs a Postgres with data (it answers as %s): this is not a new cluster. After etcd lost its "+
					"data use `synha auto bootstrap restore` on the node with the newest data; for a cluster that moves from "+
					"manual mode use `synha auto bootstrap adopt` on its leader. Nothing was changed",
					other.node, map[bool]string{true: "a primary", false: "a replica"}[other.writable])
			case !other.known && other.node != "" && !otherDown:
				return fmt.Errorf("could not ask %s whether it runs a Postgres with data (%s at %s: %v). In a new cluster its "+
					"agent runs from step 2 of the bring-up. Fix that, or, if %s is down for certain, run again with "+
					"--other-node-down. Nothing was changed", other.node, other.node, other.address, other.err, other.node)
			}
			cl, err := etcdClient(cfg, etcdCheckTimeout)
			if err != nil {
				return err
			}
			if err := requireQuorum(ctx, cl); err != nil {
				return err
			}
			now := time.Now()
			d := auto.NewDesignation(self.NodeID, auto.DesignateNew, "", self.NodeID, now, ttl)
			if err := writeDesignation(ctx, cfg, cl, d, now); err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("Designated %s to create a new database, until %s.\n", self.NodeID, d.Expires)
			if waiting {
				out.f("This node's Patroni container waits in its start guard; it starts Patroni within a few seconds. " +
					"Wait for `synha auto check --patroni` to show role primary, create the Synapse database (README), then " +
					"start Patroni on the other data node.\n")
			} else {
				out.f("Next: start the Patroni container here (`compose up -d postgres`), wait for `synha auto check --patroni` " +
					"to show role primary, create the Synapse database (README), then start Patroni on the other data node.\n")
			}
			return out.err
		},
	}
	cmd.Flags().DurationVar(&ttl, "for", auto.DefaultDesignationTTL, "how long the designation stays valid")
	cmd.Flags().BoolVar(&otherDown, "other-node-down", false, "go on although the other data node's agent cannot be asked (only when it is down for certain)")
	return cmd
}

// localPostgresAnswers looks at this node's Postgres container before a new
// cluster is designated. A container in which no Postgres answers is the
// Patroni image waiting in its start guard (the guard then checks that the
// data directory is empty): waiting is true and there is no error. A Postgres
// that answers holds data, so this is not a new cluster.
func localPostgresAnswers(ctx context.Context, cfg config.Config) (waiting bool, err error) {
	pg, state, _ := agent.OpenLocalPostgres(ctx, cfg, auto.Secrets{})
	if state != agent.LocalPostgresRunning {
		return false, nil
	}
	defer pg.Close()
	qctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, qerr := pg.InRecovery(qctx); qerr != nil {
		return true, nil
	}
	return false, errors.New("a Postgres answers in this node's Postgres container, so it holds data: this is not a new cluster. " +
		"For a cluster that moves from manual mode use `synha auto bootstrap adopt` on its leader; after etcd lost its data use " +
		"`synha auto bootstrap restore`. Nothing was changed")
}

func (a *app) bootstrapAdoptCommand() *cobra.Command {
	var ttl time.Duration
	cmd := &cobra.Command{
		Use:   "adopt",
		Short: "Check this node's running primary and let Patroni adopt it",
		Long: "For a cluster that moves from manual mode: run on the leader (L) while its manual-mode Postgres runs, " +
			"after all three nodes pass `synha auto check` and right before you convert L. It refuses unless this " +
			"Postgres is a primary, the replication and rewind roles exist and match the passwords in secrets.yaml, " +
			"and no role that can log in has an md5 password (Patroni's pg_hba.conf accepts SCRAM only). It reads the " +
			"settings Patroni would otherwise reset (max_connections and the others it passes on the command " +
			"line), writes them into this node's patroni.yml, and designates this node with the database's system " +
			"identifier. Nothing in Postgres is changed.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, self, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			secrets, err := auto.LoadSecrets(cfg.Auto.Dir)
			if err != nil {
				return fmt.Errorf("this node has no cluster secrets (%w): run `synha auto join` (or `auto init`) first", err)
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
			defer cancel()
			cl, err := etcdClient(cfg, etcdCheckTimeout)
			if err != nil {
				return err
			}
			if err := requireQuorum(ctx, cl); err != nil {
				return err
			}
			if st, err := readBootstrapState(ctx, cfg, cl); err != nil {
				return err
			} else if st.initFound {
				return fmt.Errorf("etcd already holds the cluster (%s = %q); nothing to adopt", auto.InitializeKey(cfg.Auto.Cluster), st.initialized)
			}
			in, state, err := agent.InspectLocalPostgres(ctx, cfg, secrets)
			if err != nil {
				return fmt.Errorf("inspect this node's Postgres: %w", err)
			}
			if state != agent.LocalPostgresRunning {
				return fmt.Errorf("this node's Postgres container is %s: adopt checks the running primary, so run it while the "+
					"manual-mode Postgres still runs (before README step 4)", state)
			}
			if in.InRecovery {
				return errors.New("this node's Postgres is a replica: run `synha auto bootstrap adopt` on the leader, whose Postgres is the primary")
			}
			if !auto.ValidSysID(in.SysID) {
				return fmt.Errorf("unexpected system identifier %q", in.SysID)
			}
			out := &printer{w: cmd.OutOrStdout()}
			if problems := in.Problems(cfg, secrets); len(problems) > 0 {
				out.f("This database is not ready for Patroni:\n")
				for _, p := range problems {
					out.f("  - %s\n", p)
				}
				out.f("Fix these while it still runs in manual mode, then run this command again. Nothing was changed.\n")
				if out.err != nil {
					return out.err
				}
				return &ExitError{Code: 1}
			}

			carry, overridden := auto.Carry(cfg, in.Settings)
			adopted := auto.Adopted{Node: self.NodeID, SysID: in.SysID, Read: time.Now().UTC().Truncate(time.Second), Parameters: carry}
			if err := auto.SaveAdopted(cfg.Auto.Dir, adopted); err != nil {
				return err
			}
			changed, err := auto.Rerender(cfg)
			if err != nil {
				return fmt.Errorf("render patroni.yml with the carried settings: %w", err)
			}

			now := time.Now()
			d := auto.NewDesignation(self.NodeID, auto.DesignateAdopt, in.SysID, self.NodeID, now, ttl)
			if err := writeDesignation(ctx, cfg, cl, d, now); err != nil {
				return err
			}

			out.f("Checked this node's Postgres: a primary, system identifier %s; roles %s and %s log in with the passwords "+
				"in %s; no md5 passwords.\n", in.SysID, cfg.Postgres.ReplicationUser, secrets.RewindUser, auto.FileSecrets)
			if len(carry) == 0 {
				out.f("Settings: every setting Patroni passes on the command line already has Patroni's value; nothing to carry over.\n")
			} else {
				out.f("Settings carried into patroni.yml, so Patroni keeps them instead of its defaults:\n")
				for _, k := range auto.CarriedParameters {
					if v, ok := carry[k]; ok {
						out.f("  %s = %s\n", k, v)
					}
				}
			}
			for _, o := range overridden {
				out.f("warning: %s; auto.patroni.parameters wins. A standby must have at least the primary's value of "+
					"max_connections, max_worker_processes, max_wal_senders, max_prepared_transactions and max_locks_per_transaction.\n", o)
			}
			if slices.Contains(changed, auto.DirPatroni+"/"+auto.FilePatroniConfig) {
				out.f("Updated %s/%s.\n", auto.DirPatroni, auto.FilePatroniConfig)
			}
			if in.SyncNames.Value != "" {
				out.f("Note: synchronous_standby_names is %q (from %s). The Patroni image removes it from postgresql.auto.conf "+
					"before Patroni starts; Patroni sets it itself.\n", in.SyncNames.Value, orDefaultStr(in.SyncNames.File, in.SyncNames.Source))
			}
			out.f("\nDesignated %s to adopt this database, until %s.\n", self.NodeID, d.Expires)
			out.f("Next: convert this node now (README step 4): stop Synapse, the agent and Postgres, then start the Patroni " +
				"container and the agent in mode auto. Then convert the standby at once (step 5).\n")
			return out.err
		},
	}
	cmd.Flags().DurationVar(&ttl, "for", auto.DefaultDesignationTTL, "how long the designation stays valid")
	return cmd
}

func (a *app) bootstrapRestoreCommand() *cobra.Command {
	var ttl time.Duration
	var sysid string
	var yes, otherDown bool
	cmd := &cobra.Command{
		Use:   "restore --sysid ID",
		Short: "After etcd lost its data: let this node create the cluster again from its data",
		Long: "Only for the runbook \"Restore after losing etcd entirely\". After etcd lost its data, Patroni has demoted " +
			"the primary, so no data directory is a primary's and `adopt` cannot be used. Compare the data nodes first: " +
			"each waiting Patroni container logs its data directory's system identifier, timeline and latest checkpoint " +
			"(`compose logs --tail 20 postgres`). Run this on the node with the newest data, with its system identifier. " +
			"It refuses while etcd holds a cluster or synha's leader record, while the other data node reports a writable " +
			"Postgres, and when the other data node's agent cannot be asked, unless --other-node-down says it is down. " +
			"The other data node's Patroni waits until the designated node holds the leader lock. If the designated node's " +
			"Patroni registered the cluster but never takes the lock, run it on the other node to designate that one instead.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, self, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			if !auto.ValidSysID(sysid) {
				return errors.New("--sysid must be the system identifier the guard logged for this node's data directory (at least 10 digits)")
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
			defer cancel()
			cl, err := etcdClient(cfg, etcdCheckTimeout)
			if err != nil {
				return err
			}
			if err := requireQuorum(ctx, cl); err != nil {
				return err
			}
			st, err := readBootstrapState(ctx, cfg, cl)
			if err != nil {
				return err
			}
			// replacing is the designation of another node whose restore
			// stalled: its Patroni registered the cluster (the initialize
			// key) but nobody holds the leader lock. This node's start guard
			// waits for that node's lock; designating this node ends the wait.
			var replacing *auto.Designation
			if st.initFound {
				stalled, err := stalledRestore(ctx, cfg, cl, st, self.NodeID, sysid, time.Now())
				if err != nil {
					return err
				}
				if stalled == nil {
					return fmt.Errorf("etcd holds a cluster (%s = %q): this is not a restore. Start the other nodes' Patroni containers; "+
						"they join it", auto.InitializeKey(cfg.Auto.Cluster), st.initialized)
				}
				replacing = stalled
			}
			secrets, _ := auto.LoadSecrets(cfg.Auto.Dir)
			if in, state, err := agent.InspectLocalPostgres(ctx, cfg, secrets); err == nil && state == agent.LocalPostgresRunning && !in.InRecovery {
				return errors.New("this node's Postgres runs as a primary: this is a migration, not a restore; use `synha auto bootstrap adopt`")
			}
			if v, _, found, err := cl.Get(ctx, auto.LeaderRecordKey(cfg.Auto.Cluster)); err != nil {
				return fmt.Errorf("read synha's leader record: %w", err)
			} else if found {
				return fmt.Errorf("etcd holds synha's leader record (%s): this etcd did not lose its data, so this is not a restore. "+
					"Run `synha status` on both data nodes; nothing was changed", strings.TrimSpace(string(v)))
			}
			if lost, err := a.localStoreLost(ctx); err == nil && lost != "" {
				return fmt.Errorf("this node's agent holds the coordination store as lost (%s) and keeps Postgres stopped. "+
					"Acknowledge the new etcd first, on both data nodes: `synha auto accept-store`, then start Postgres "+
					"(`compose start postgres`) as the runbook says; nothing was changed", lost)
			}
			other := askOtherDataNode(ctx, cfg)
			switch {
			case other.known && other.writable:
				return fmt.Errorf("%s reports a writable Postgres: a primary still runs there. Restoring here would make a second "+
					"one; nothing was changed", other.node)
			case !other.known && !otherDown:
				return fmt.Errorf("could not ask %s whether its Postgres accepts writes (%s: %v). Restoring while a primary still "+
					"runs there makes a second primary. Fix the connection and run again, or, only if %s is down for certain "+
					"(powered off, or its Postgres container stopped), run again with --other-node-down; nothing was changed",
					other.node, other.address, other.err, other.node)
			}
			if !yes {
				in := cmd.InOrStdin()
				c := Confirmer{In: in, Out: cmd.ErrOrStderr(), Interactive: a.opts.interactive(in)}
				prompt := fmt.Sprintf("This lets %s's Patroni create the cluster again from its data directory (system "+
					"identifier %s) and become the primary. Any write that only the other data node has is lost when it "+
					"rejoins. Use it only after etcd lost its data and when this node has the newest data (higher timeline, "+
					"then later checkpoint). Continue?", self.NodeID, sysid)
				if replacing != nil {
					prompt = fmt.Sprintf("%s was designated to restore the cluster (until %s) and its Patroni registered it, but "+
						"nobody holds the leader lock: its start has stalled. This designates %s instead: its Patroni starts, finds "+
						"the cluster registered and unlocked, and takes the lock. If %s's Patroni takes it first after all, %s "+
						"joins it as a replica. %s", replacing.Node, replacing.Expires, self.NodeID, replacing.Node, self.NodeID, prompt)
				}
				if !other.known {
					prompt = fmt.Sprintf("%s could NOT be asked whether its Postgres accepts writes (%v). You state that it is "+
						"down. If its Postgres in fact runs as a primary, restoring here makes a second primary, and the writes "+
						"on one of the two are lost when they meet. %s", other.node, other.err, prompt)
				}
				if err := c.Confirm(prompt, "--yes"); err != nil {
					return err
				}
			}
			now := time.Now()
			d := auto.NewDesignation(self.NodeID, auto.DesignateRestore, sysid, self.NodeID, now, ttl)
			out := &printer{w: cmd.OutOrStdout()}
			if replacing != nil {
				if err := replaceStalledRestore(ctx, cfg, cl, st, d); err != nil {
					return err
				}
				out.f("Designated %s to restore the cluster from its data (system identifier %s), until %s, instead of %s, "+
					"whose Patroni registered the cluster but did not take the leader lock.\n", self.NodeID, sysid, d.Expires, replacing.Node)
				out.f("This node's waiting Patroni container starts within a few seconds; check with `compose logs --tail 20 postgres` " +
					"and `synha status`. Find out on the other node why its Patroni did not take the lock.\n")
				return out.err
			}
			if err := writeDesignation(ctx, cfg, cl, d, now); err != nil {
				return err
			}
			out.f("Designated %s to restore the cluster from its data (system identifier %s), until %s.\n", self.NodeID, sysid, d.Expires)
			out.f("Its waiting Patroni container starts within a few seconds; check with `compose logs --tail 20 postgres` " +
				"and `synha status`. Then the other data node's Patroni starts by itself and rejoins.\n")
			return out.err
		},
	}
	cmd.Flags().StringVar(&sysid, "sysid", "", "the system identifier of this node's data directory, as the guard logged it")
	cmd.Flags().DurationVar(&ttl, "for", auto.DefaultDesignationTTL, "how long the designation stays valid")
	cmd.Flags().BoolVar(&yes, "yes", false, "do not ask for confirmation")
	cmd.Flags().BoolVar(&otherDown, "other-node-down", false, "go on although the other data node's agent cannot be asked; only when that node is down for certain")
	return cmd
}

// stalledRestore returns the designation of another node whose restore
// stalled, which `bootstrap restore` on this node may replace: an unexpired
// restore designation of another node, an initialize key that holds this
// node's system identifier (that node's Patroni registered the same
// database), and no Patroni leader key. nil when any of that does not hold.
func stalledRestore(ctx context.Context, cfg config.Config, cl *etcdgw.Client, st bootstrapState, self, sysid string,
	now time.Time) (*auto.Designation, error) {
	// An unparsable designation is not one this command replaces.
	d := st.desig
	replaceable := st.desigErr == nil && d != nil && d.Mode == auto.DesignateRestore && d.Node != self && !d.Expired(now) &&
		st.initialized == sysid
	if !replaceable {
		return nil, nil
	}
	_, _, found, err := cl.Get(ctx, auto.PatroniLeaderKey(cfg.Auto.Cluster))
	if err != nil {
		return nil, fmt.Errorf("read %s from etcd: %w", auto.PatroniLeaderKey(cfg.Auto.Cluster), err)
	}
	if found {
		return nil, nil
	}
	return d, nil
}

// replaceStalledRestore writes d over the stalled designation read in st, in
// one transaction that checks the designation and the initialize key are as
// read and that nobody holds Patroni's leader lock.
func replaceStalledRestore(ctx context.Context, cfg config.Config, cl *etcdgw.Client, st bootstrapState, d auto.Designation) error {
	key := auto.BootstrapKey(cfg.Auto.Cluster)
	ok, err := cl.PutIfModRevisions(ctx, key, d.Marshal(), map[string]int64{
		key: st.desigRev, auto.InitializeKey(cfg.Auto.Cluster): st.initRev, auto.PatroniLeaderKey(cfg.Auto.Cluster): 0,
	})
	if err != nil {
		return fmt.Errorf("write the designation: %w", err)
	}
	if !ok {
		return errors.New("the designation, the cluster or Patroni's leader lock changed while this command ran; run `synha auto bootstrap show`")
	}
	return nil
}

// otherNode is what the other data node's agent said about its Postgres.
type otherNode struct {
	node, address string
	// known is false when the agent could not be asked: no answer, a
	// refusal (a token that does not match, for example), or an answer from
	// another node. Then running and writable say nothing.
	known             bool
	running, writable bool
	// epoch is the other agent's own epoch, the floor it knows.
	epoch uint64
	err   error
}

// askOtherDataNode asks the other data node's agent, over its peer API with
// the cluster token, whether its Postgres runs and accepts writes.
func askOtherDataNode(ctx context.Context, cfg config.Config) otherNode {
	other, ok := cfg.OtherData()
	if !ok {
		return otherNode{err: errors.New("auto.members lists no other data node")}
	}
	o := otherNode{node: other.NodeID}
	tok, err := auto.ReadSecretFile(cfg.ClusterTokenFile)
	switch {
	case err != nil:
		o.err = fmt.Errorf("read the cluster token to ask with: %w", err)
		return o
	case tok == "":
		o.err = fmt.Errorf("this node has no cluster token to ask with: %s is missing or empty", cfg.ClusterTokenFile)
		return o
	}
	if p, err := agent.NewPeerRegistry(cfg.StateDir).Load(); err == nil && p != nil && p.NodeID == other.NodeID {
		o.address = p.APIAddress
	}
	if o.address == "" {
		port := "7480"
		if _, pt, err := net.SplitHostPort(cfg.Listen.Peer); err == nil && pt != "" {
			port = pt
		}
		o.address = net.JoinHostPort(other.Address, port)
	}
	cctx, cancel := context.WithTimeout(ctx, cfg.Peer.Timeout)
	defer cancel()
	st, err := api.NewPeerClient(o.address, tok, cfg.Peer.Timeout).State(cctx)
	switch {
	case err != nil:
		o.err = err
	case st.NodeID != other.NodeID:
		o.err = fmt.Errorf("the agent at %s is %q, not %s", o.address, st.NodeID, other.NodeID)
	default:
		o.known, o.running, o.writable, o.epoch = true, st.PostgresRunning || st.PostgresWritable, st.PostgresWritable, st.Epoch
	}
	return o
}

func (a *app) bootstrapShowCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "show",
		Short: "Show whether the cluster exists in etcd and who is designated",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAutoAny()
			if err != nil {
				return err
			}
			cl, err := etcdClient(cfg, etcdCheckTimeout)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), time.Minute)
			defer cancel()
			st, err := readBootstrapState(ctx, cfg, cl)
			if err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("%s\n", describeBootstrap(st, time.Now()))
			return out.err
		},
	}
}

func describeBootstrap(st bootstrapState, now time.Time) string {
	var b strings.Builder
	switch {
	case st.initFound && auto.ValidSysID(st.initialized):
		fmt.Fprintf(&b, "Cluster: exists in etcd, system identifier %s.", st.initialized)
	case st.initFound:
		fmt.Fprintf(&b, "Cluster: being created (initialize key %q).", st.initialized)
	default:
		b.WriteString("Cluster: not in etcd yet.")
	}
	switch {
	case st.desig == nil:
		b.WriteString(" Designation: none.")
	case st.desigErr != nil:
		fmt.Fprintf(&b, " Designation: unreadable: %v.", st.desigErr)
	case st.desig.Expired(now):
		fmt.Fprintf(&b, " Designation: %s (%s), expired %s.", st.desig.Node, st.desig.Mode, st.desig.Expires)
	default:
		fmt.Fprintf(&b, " Designation: %s may %s until %s", st.desig.Node, map[string]string{auto.DesignateNew: "create a new database",
			auto.DesignateAdopt: "adopt its data", auto.DesignateRestore: "restore the cluster from its data"}[st.desig.Mode], st.desig.Expires)
		if st.desig.SysID != "" {
			fmt.Fprintf(&b, " (system identifier %s)", st.desig.SysID)
		}
		b.WriteString(".")
	}
	return b.String()
}

func (a *app) bootstrapClearCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "clear",
		Short: "Remove the designation",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAutoAny()
			if err != nil {
				return err
			}
			cl, err := etcdClient(cfg, etcdCheckTimeout)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), time.Minute)
			defer cancel()
			deleted, err := cl.Delete(ctx, auto.BootstrapKey(cfg.Auto.Cluster))
			if err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			if deleted {
				out.f("Removed the designation.\n")
			} else {
				out.f("There was no designation.\n")
			}
			return out.err
		},
	}
}

// --- finish-migration -----------------------------------------------------------

func (a *app) autoFinishMigrationCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "finish-migration",
		Short: "Clean up after both data nodes run under Patroni",
		Long: "Run on each data node after README step 5, when both nodes run under Patroni and the standby streams. " +
			"It drops manual mode's replication slots (synha_<node>) that are no longer in use from the local Postgres, " +
			"which Patroni leaves alone and which would otherwise hold WAL, and removes the bootstrap designation.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			if cfg.Mode != config.ModeAuto {
				return errors.New("this node still has mode: manual; finish the migration first")
			}
			rt, err := auto.LoadRuntime(cfg.Auto.Dir)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
			defer cancel()
			pc := &patroni.Client{BaseURL: cfg.PatroniURL(), Username: rt.Secrets.PatroniRESTUser, Password: rt.Secrets.PatroniRESTPassword}
			cluster, err := pc.Cluster(ctx)
			if err != nil {
				return fmt.Errorf("ask the local Patroni for the cluster: %w", err)
			}
			streaming := 0
			for _, m := range cluster.Members {
				if m.Role == "replica" && m.State == "streaming" {
					streaming++
				}
			}
			if len(cluster.Members) < 2 || streaming < 1 {
				return fmt.Errorf("the local Patroni lists %d member(s) and %d streaming replica(s): convert the standby (README step 5) and "+
					"wait until it streams before you finish", len(cluster.Members), streaming)
			}
			out := &printer{w: cmd.OutOrStdout()}
			dropped, err := agent.DropLegacySlots(ctx, cfg, rt.Secrets)
			if err != nil {
				return err
			}
			if len(dropped) == 0 {
				out.f("No unused manual-mode replication slot here.\n")
			} else {
				out.f("Dropped manual mode's unused replication slots: %s.\n", strings.Join(dropped, ", "))
			}
			cl := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, etcdCheckTimeout)
			if deleted, err := cl.Delete(ctx, auto.BootstrapKey(cfg.Auto.Cluster)); err != nil {
				out.f("warning: could not remove the bootstrap designation: %v\n", err)
			} else if deleted {
				out.f("Removed the bootstrap designation.\n")
			}
			out.f("Run this on the other data node too, then `synha auto check` and `synha status` on both.\n")
			return out.err
		},
	}
}
