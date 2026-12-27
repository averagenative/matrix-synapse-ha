package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// --- render and renew -------------------------------------------------------------

func (a *app) autoRenderCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "render",
		Short: "Write this node's generated files again from config.yaml",
		Long: "Writes etcd.env, the certificate copies in etcd/ and, on a data node, patroni.yml and patroni/tls/ " +
			"again from config.yaml and the material already in auto.dir. It never creates a CA, a certificate or a " +
			"password, so it is safe on any node, the issuing node included. Use it after a change to config.yaml. " +
			"It prints the files that changed and what has to be restarted to use them.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAutoAny()
			if err != nil {
				return err
			}
			changed, err := auto.Rerender(cfg)
			if err != nil {
				return err
			}
			// An auto.dir raised to 0711 with nothing else changed is not
			// "Nothing changed".
			out := &printer{w: cmd.OutOrStdout()}
			if raiseAutoDir(out, cfg) && len(changed) == 0 || out.err != nil {
				return out.err
			}
			return printRendered(cmd, changed)
		},
	}
}

func printRendered(cmd *cobra.Command, changed []string) error {
	out := &printer{w: cmd.OutOrStdout()}
	if len(changed) == 0 {
		out.f("Nothing changed.\n")
		return out.err
	}
	out.f("Changed: %s\n", strings.Join(changed, ", "))
	has := func(prefix string) bool {
		return slices.ContainsFunc(changed, func(f string) bool { return strings.HasPrefix(f, prefix) })
	}
	switch {
	case slices.Contains(changed, auto.FileEtcdEnv):
		out.f("etcd reads etcd.env only when its container is created: `compose up -d --force-recreate etcd`, " +
			"on one node at a time, waiting for `synha auto check` to show 3 of 3 members in between.\n")
	case has(auto.DirEtcd + "/"):
		out.f("etcd reads its certificate again for each new connection; nothing to restart.\n")
	}
	if has(auto.DirPatroni + "/") {
		out.f("Patroni reads patroni.yml and its certificates when its container starts. Restart the standby's " +
			"Patroni container first (`compose restart postgres`), then move the leader with `synha switchover` and " +
			"restart the other. Settings under bootstrap.dcs apply only when a cluster is created.\n")
	}
	if has(auto.FileCert) || has(auto.FileKey) {
		out.f("Restart the synha container so the agent uses the new certificate.\n")
	}
	return out.err
}

func (a *app) autoRenewCommand() *cobra.Command {
	var hosts []string
	cmd := &cobra.Command{
		Use:   "renew",
		Short: "Issue this node's certificate again (issuing node), or say how",
		Long: "On the issuing node: issues a new certificate for this node from the same CA, with the names of the " +
			"current one plus --host, and writes it and its copies. No other member is affected. On any other node it " +
			"prints the two commands that renew its certificate: `synha auto allow-enroll` on the issuing node and the " +
			"join command it prints, run here. The CA certificate itself cannot be renewed in place; see the README.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, _, err := a.loadAutoAny()
			if err != nil {
				return err
			}
			if !auto.HasCAKey(cfg) {
				out := &printer{w: cmd.OutOrStdout()}
				out.f("This node does not hold the CA key. To renew its certificate:\n"+
					"  1. On the issuing node: synha auto allow-enroll %s\n"+
					"  2. Here: run the join command it prints (`synha auto join ...` on a data node, `synha witness init ...` on the witness).\n"+
					"  3. Here: restart the synha container; etcd picks up the new certificate by itself, and on a data node "+
					"restart Patroni as `synha auto render` describes.\n", cfg.NodeID)
				return out.err
			}
			changed, err := auto.Rerender(cfg, auto.WithReissue(time.Now(), hosts...))
			if err != nil {
				return err
			}
			return printRendered(cmd, changed)
		},
	}
	cmd.Flags().StringSliceVar(&hosts, "host", nil, "another name the new certificate must cover (repeatable)")
	return cmd
}

// --- etcd membership --------------------------------------------------------------

func (a *app) autoMemberCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "member",
		Short: "Replace an etcd member that lost its data",
		Long: "An etcd member whose data directory is lost cannot simply start again: etcd refuses a member that is " +
			"listed as bootstrapped but has no data. The repair is two commands: `member replace NODE_ID` on a " +
			"healthy node removes the member from the cluster and adds it back, and `member rejoin` on the repaired " +
			"node points its etcd at a fresh data directory that joins the running cluster.",
	}
	cmd.AddCommand(a.memberReplaceCommand(), a.memberRemoveCommand(), a.memberRejoinCommand(), a.memberResetCommand())
	return cmd
}

// answering is a configured endpoint that answered the status probe, and the
// ID of the member behind it.
type answering struct{ endpoint, memberID string }

// memberHealth reads the member list and which configured members answer:
// by member ID, and as the endpoints that answered, in the client's order
// (this node first).
func memberHealth(ctx context.Context, cfg config.Config, cl *etcdgw.Client) ([]etcdgw.Member, map[string]bool, []answering, error) {
	members, err := cl.Members(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read the etcd member list: %w", err)
	}
	up := map[string]bool{}
	var reach []answering
	for _, d := range cl.StatusDetails(ctx) {
		if d.Reachable {
			up[d.MemberID] = true
			reach = append(reach, answering{d.Endpoint, d.MemberID})
		}
	}
	return members, up, reach, nil
}

// configuredFor returns the configured member an etcd member stands for: by
// name, or by peer URL for one that has not started yet.
func configuredFor(cfg config.Config, e etcdgw.Member) (config.Member, bool) {
	for _, m := range cfg.Auto.Members {
		if e.Name == m.NodeID || (e.Name == "" && slices.Contains(e.PeerURLs, auto.EtcdPeerURL(cfg, m))) {
			return m, true
		}
	}
	return config.Member{}, false
}

func findEtcdMember(members []etcdgw.Member, name, peerURL string) (etcdgw.Member, bool) {
	for _, m := range members {
		if (name != "" && m.Name == name) || slices.Contains(m.PeerURLs, peerURL) {
			return m, true
		}
	}
	return etcdgw.Member{}, false
}

func (a *app) memberReplaceCommand() *cobra.Command {
	var force bool
	cmd := &cobra.Command{
		Use:   "replace NODE_ID",
		Short: "Remove a member that lost its etcd data and add it back (run on a healthy node)",
		Long: "Run on a node whose etcd is healthy. Refuses unless the cluster has quorum without NODE_ID, and unless " +
			"NODE_ID's etcd does not answer (it lost its data or its machine; --force overrides the second check). " +
			"Then removes NODE_ID from the etcd cluster and adds it back with the peer URL from auto.members, so it " +
			"can rejoin empty. The add goes to this node's etcd first. A member refuses it as \"unhealthy cluster\" " +
			"until its own connections to the others have lasted 5 s, and such a refusal changes nothing, so the " +
			"command then asks the next member that answers at once; when all have refused, it asks them again in " +
			"turn every 2 s for up to a minute. Before each further try it lists the members, and it never adds a " +
			"member whose peer URL is listed already. Run `synha auto member rejoin` on NODE_ID next.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, _, err := a.loadAutoAny()
			if err != nil {
				return err
			}
			target, ok := memberOf(cfg, args[0])
			if !ok {
				return fmt.Errorf("%s is not listed in auto.members; for a stale member that is not, use `synha auto member remove`", args[0])
			}
			if target.NodeID == cfg.NodeID {
				return errors.New("run this on another, healthy node: this node's etcd is the one to replace")
			}
			cl, err := etcdClient(cfg, etcdCheckTimeout)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), time.Minute)
			defer cancel()
			members, up, reach, err := memberHealth(ctx, cfg, cl)
			if err != nil {
				return err
			}
			// etcd adds a member only while it reaches every voting member,
			// so a stale member that is not configured makes the add after
			// the remove fail every time.
			for _, m := range members {
				if _, ok := configuredFor(cfg, m); !ok {
					return fmt.Errorf("etcd lists member %s (%s, %s), which is not in auto.members: remove it first with "+
						"`synha auto member remove %s`; nothing was changed", m.ID, orDefaultStr(m.Name, "never started"),
						strings.Join(m.PeerURLs, ","), m.ID)
				}
			}
			peerURL := auto.EtcdPeerURL(cfg, target)
			old, found := findEtcdMember(members, target.NodeID, peerURL)
			others := 0
			for _, m := range members {
				if m.ID != old.ID && up[m.ID] {
					others++
				}
			}
			n := len(members)
			if found {
				n-- // the cluster after the removal
			}
			if others < n/2+1 {
				return fmt.Errorf("only %d other member(s) answer, and a cluster of %d needs %d: replacing %s now would lose quorum. "+
					"Bring the other members back first; nothing was changed", others, n, n/2+1, target.NodeID)
			}
			if found && up[old.ID] && !force {
				return fmt.Errorf("%s's etcd answers and is healthy: replacing it would throw away a working member. If its data "+
					"really is broken, stop its etcd container and run this again, or give --force; nothing was changed", target.NodeID)
			}
			rt, err := auto.LoadRuntime(cfg.Auto.Dir)
			if err != nil {
				return err
			}
			mcl := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, etcdMemberTimeout)
			// The add goes to one member at a time, in the order of the
			// status probe (this node first), and only to members of the
			// cluster just listed that answered it: never to NODE_ID's
			// endpoint, which may answer for a cluster of its own.
			var targets []addTarget
			for _, r := range reach {
				i := slices.IndexFunc(members, func(m etcdgw.Member) bool { return m.ID == r.memberID })
				if i < 0 || members[i].ID == old.ID || members[i].Name == target.NodeID || slices.Contains(members[i].PeerURLs, peerURL) {
					continue
				}
				targets = append(targets, addTarget{name: memberLabel(members, r), cl: etcdgw.New([]string{r.endpoint}, rt.TLS, etcdMemberTimeout)})
			}
			if len(targets) == 0 { // not reached: the quorum check above counts the same members
				return fmt.Errorf("no member other than %s answers to take the add; nothing was changed", target.NodeID)
			}
			list := func(ctx context.Context) ([]etcdgw.Member, error) {
				lctx, lcancel := context.WithTimeout(ctx, etcdCheckTimeout)
				defer lcancel()
				return cl.Members(lctx)
			}
			// The removal, the refusals within memberAddWait, a list before
			// each further try, and one last add that etcd answers slowly.
			budget := 2*etcdMemberTimeout + memberAddWait + time.Duration(len(targets))*etcdCheckTimeout + 10*time.Second
			mctx, mcancel := context.WithTimeout(cmd.Context(), budget)
			defer mcancel()
			out := &printer{w: cmd.OutOrStdout()}
			if found {
				if _, err := mcl.MemberRemove(mctx, old.ID); err != nil {
					return fmt.Errorf("remove %s (member %s): %w. Run this command again: it lists the members first, "+
						"and if the removal went through it only adds %s back", target.NodeID, old.ID, err, target.NodeID)
				}
				out.f("Removed %s (etcd member %s) from the cluster.\n", target.NodeID, old.ID)
			}
			removedID := ""
			if found {
				removedID = old.ID
			}
			added, after, err := addMemberBack(mctx, targets, list, peerURL, removedID, out)
			if err != nil {
				return fmt.Errorf("add %s back with peer URL %s: %w; the cluster now has %d members: run this command again", target.NodeID, peerURL, err, n)
			}
			out.f("Added %s back as member %s with peer URL %s. The cluster lists:\n", target.NodeID, added.ID, peerURL)
			for _, m := range after {
				name := orDefaultStr(m.Name, "(not started yet)")
				out.f("  %s  %s  %s\n", m.ID, name, strings.Join(m.PeerURLs, ","))
			}
			out.f("\nNext, on %s:\n  synha auto member rejoin\n  compose up -d --force-recreate etcd\n  synha auto check\n", target.NodeID)
			return out.err
		},
	}
	cmd.Flags().BoolVar(&force, "force", false, "replace the member although its etcd answers")
	return cmd
}

// memberAddWait bounds how long `member replace` asks etcd again to add the
// member back while etcd refuses with "unhealthy cluster", and memberAddRetry
// is the pause after every member asked has refused, before it asks them
// again; variables for tests. etcd refuses an add until the member that
// takes it has been connected for 5 s (HealthInterval) to the other members
// that remain; right after a removal, or while a peer stream reconnects over
// a poor link, that takes a moment. A minute is 12 such intervals, and also
// covers an etcd election (one or two election timeouts, 5 to 10 s with
// auto.etcd's 5 s) that may break a stream on the way. Connections that
// cannot last 5 s within a minute are something to look at, not to wait out.
var (
	memberAddWait  = time.Minute
	memberAddRetry = 2 * time.Second
)

// addTarget is a member that `member replace` may ask to add the member
// back: a client for its endpoint alone, and the name it is shown by.
type addTarget struct {
	name string
	cl   *etcdgw.Client
}

// memberLabel names the member behind an endpoint that answered: its etcd
// name (the node ID), else the endpoint.
func memberLabel(members []etcdgw.Member, r answering) string {
	for _, m := range members {
		if m.ID == r.memberID && m.Name != "" {
			return m.Name
		}
	}
	return r.endpoint
}

// addMemberBack adds a member with peerURL, asking the targets one at a time
// in their order (D55). etcd's "unhealthy cluster" (etcdgw.UnhealthyCluster)
// is the strict reconfiguration check of the member that took the request,
// given before it proposes anything: the add was not applied, and another
// member, whose own connections have lasted 5 s, may accept it at once. So
// each such refusal moves the add to the next target at once; when every
// target has refused, it waits memberAddRetry and asks them in the same
// order again, until memberAddWait is up. Any other failure ends it at once:
// one whose outcome is unknown must never be followed by a second add, and
// the other refusals hold for the whole cluster.
//
// Before each try after the first it lists the members (list): a member with
// peerURL other than removedID, the one just removed (a view that lags can
// still list it), means an add went through, and none is sent again. The
// first try needs no list: the caller listed the members before the removal.
// The error names the members that refused and how often.
func addMemberBack(ctx context.Context, targets []addTarget, list func(context.Context) ([]etcdgw.Member, error),
	peerURL, removedID string, out *printer) (etcdgw.Member, []etcdgw.Member, error) {
	start := time.Now()
	refusals := make([]int, len(targets))
	refusedBy := func() string {
		var parts []string
		for i, t := range targets {
			switch {
			case refusals[i] == 1:
				parts = append(parts, t.name+" once")
			case refusals[i] > 1:
				parts = append(parts, fmt.Sprintf("%s %d times", t.name, refusals[i]))
			}
		}
		return strings.Join(parts, ", ")
	}
	var names []string
	for _, t := range targets {
		names = append(names, t.name)
	}
	tries := 0
	var last error
	for round := 0; ; round++ {
		for i, t := range targets {
			if tries > 0 {
				members, err := list(ctx)
				if err != nil {
					return etcdgw.Member{}, nil, fmt.Errorf("list the members before asking again, so as not to add the member "+
						"twice: %w (etcd had refused the add as unhealthy: %s)", err, refusedBy())
				}
				for _, m := range members {
					if m.ID != removedID && slices.Contains(m.PeerURLs, peerURL) {
						out.f("etcd lists a member with peer URL %s already (member %s): an earlier try or another run added it, "+
							"so it is not added again.\n", peerURL, m.ID)
						return m, members, nil
					}
				}
			}
			tries++
			added, after, err := t.cl.MemberAdd(ctx, []string{peerURL})
			switch {
			case err == nil:
				if tries > 1 {
					out.f("etcd on %s accepted the add.\n", t.name)
				}
				return added, after, nil
			case !etcdgw.UnhealthyCluster(err):
				if tries > 1 {
					err = fmt.Errorf("%w (asked after etcd refused the add as unhealthy: %s)", err, refusedBy())
				}
				return etcdgw.Member{}, nil, err
			}
			refusals[i]++
			last = err
			if round == 0 {
				next := ""
				if i+1 < len(targets) {
					next = fmt.Sprintf(" Asking %s instead.", targets[i+1].name)
				} else if len(targets) > 1 {
					next = fmt.Sprintf(" Asking %s again in turn every %s for up to %s.", strings.Join(names, ", "), memberAddRetry, memberAddWait)
				} else {
					next = fmt.Sprintf(" Asking again every %s for up to %s.", memberAddRetry, memberAddWait)
				}
				if i == 0 {
					out.f("etcd refuses the add for now (unhealthy cluster) on %s: the member that takes it must have been "+
						"connected to the other members for 5 s first.%s\n", t.name, next)
				} else {
					out.f("etcd on %s refuses it too.%s\n", t.name, next)
				}
			}
			if ctx.Err() != nil {
				return etcdgw.Member{}, nil, fmt.Errorf("%w (etcd had refused the add as unhealthy: %s: %w)", ctx.Err(), refusedBy(), err)
			}
		}
		if time.Since(start)+memberAddRetry > memberAddWait {
			return etcdgw.Member{}, nil, fmt.Errorf("etcd still refused after %d tries in %s, on every member that answers (%s), "+
				"because the member that took the request had not been connected to the other members for 5 s: %w", tries,
				time.Since(start).Round(100*time.Millisecond), refusedBy(), last)
		}
		select {
		case <-ctx.Done():
			return etcdgw.Member{}, nil, fmt.Errorf("%w (etcd had refused the add as unhealthy: %s: %w)", ctx.Err(), refusedBy(), last)
		case <-time.After(memberAddRetry):
		}
	}
}

func (a *app) memberRemoveCommand() *cobra.Command {
	var yes bool
	cmd := &cobra.Command{
		Use:   "remove NAME_OR_ID",
		Short: "Remove a stale etcd member that is not in auto.members",
		Long: "For a member that `synha auto check` reports as not configured, for example one left over from a repair. " +
			"It refuses to remove a configured member (use `member replace`) and to remove a member when the rest would " +
			"lose quorum.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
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
			members, up, _, err := memberHealth(ctx, cfg, cl)
			if err != nil {
				return err
			}
			i := slices.IndexFunc(members, func(m etcdgw.Member) bool { return m.Name == args[0] || m.ID == args[0] })
			if i < 0 {
				return fmt.Errorf("no etcd member is named or has the ID %s", args[0])
			}
			victim := members[i]
			for _, m := range cfg.Auto.Members {
				if victim.Name == m.NodeID || slices.Contains(victim.PeerURLs, auto.EtcdPeerURL(cfg, m)) {
					return fmt.Errorf("%s is the configured member %s: use `synha auto member replace %s`", args[0], m.NodeID, m.NodeID)
				}
			}
			others := 0
			for _, m := range members {
				if m.ID != victim.ID && up[m.ID] {
					others++
				}
			}
			if n := len(members) - 1; others < n/2+1 {
				return fmt.Errorf("only %d member(s) would answer out of %d; nothing was changed", others, n)
			}
			if !yes {
				in := cmd.InOrStdin()
				c := Confirmer{In: in, Out: cmd.ErrOrStderr(), Interactive: a.opts.interactive(in)}
				if err := c.Confirm(fmt.Sprintf("Remove etcd member %s (%s, %s) from the cluster?", victim.ID,
					orDefaultStr(victim.Name, "never started"), strings.Join(victim.PeerURLs, ",")), "--yes"); err != nil {
					return err
				}
			}
			mcl, err := etcdClient(cfg, etcdMemberTimeout)
			if err != nil {
				return err
			}
			mctx, mcancel := context.WithTimeout(cmd.Context(), etcdMemberTimeout+10*time.Second)
			defer mcancel()
			if _, err := mcl.MemberRemove(mctx, victim.ID); err != nil {
				return fmt.Errorf("%w. Run this command again: it says so if the member is gone already", err)
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("Removed etcd member %s.\n", victim.ID)
			return out.err
		},
	}
	cmd.Flags().BoolVar(&yes, "yes", false, "do not ask for confirmation")
	return cmd
}

func (a *app) memberRejoinCommand() *cobra.Command {
	var yes bool
	cmd := &cobra.Command{
		Use:   "rejoin",
		Short: "Let this node's etcd join the running cluster with a fresh data directory",
		Long: "Run on the node whose etcd lost its data, after `synha auto member replace` for it on a healthy node. It " +
			"checks that the running cluster lists this node as added but not started, then, after confirmation, " +
			"writes etcd.env so that etcd starts in a new, empty data directory inside the same volume, with " +
			"initial-cluster-state existing and the cluster's current member list. The old data directory is left " +
			"untouched and unused. Then recreate the etcd container.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, self, err := a.loadAutoAny()
			if err != nil {
				return err
			}
			rt, err := auto.LoadRuntime(cfg.Auto.Dir)
			if err != nil {
				return err
			}
			// Ask the other members: this node's etcd is the broken one.
			var others []string
			for _, ep := range cfg.EtcdEndpoints() {
				if ep != cfg.EtcdEndpoints()[0] {
					others = append(others, ep)
				}
			}
			cl := etcdgw.New(others, rt.TLS, etcdCheckTimeout)
			ctx, cancel := context.WithTimeout(cmd.Context(), time.Minute)
			defer cancel()
			members, err := cl.Members(ctx)
			if err != nil {
				return fmt.Errorf("ask the other members for the member list: %w", err)
			}
			peerURL := auto.EtcdPeerURL(cfg, self)
			me, found := findEtcdMember(members, "", peerURL)
			switch {
			case !found:
				return fmt.Errorf("the cluster does not list %s (%s): run `synha auto member replace %s` on a healthy node first",
					self.NodeID, peerURL, self.NodeID)
			case me.Name != "":
				return fmt.Errorf("the cluster lists %s as a started member (%s): its old identity is still in the cluster, and "+
					"joining with an empty data directory under it is not safe. Run `synha auto member replace %s` on a "+
					"healthy node first", self.NodeID, me.ID, self.NodeID)
			}
			var initial []string
			for _, m := range members {
				name := m.Name
				if m.ID == me.ID {
					name = self.NodeID
				}
				if name == "" {
					return fmt.Errorf("member %s (%s) has not started either; repair one member at a time", m.ID, strings.Join(m.PeerURLs, ","))
				}
				for _, u := range m.PeerURLs {
					initial = append(initial, name+"="+u)
				}
			}
			st, err := auto.LoadEtcdState(cfg.Auto.Dir)
			if err != nil {
				return err
			}
			gen := st.Generation + 1
			dataDir := fmt.Sprintf("%s/gen-%d", auto.EtcdDataDir, gen)
			if !yes {
				in := cmd.InOrStdin()
				c := Confirmer{In: in, Out: cmd.ErrOrStderr(), Interactive: a.opts.interactive(in)}
				prompt := fmt.Sprintf("This node's etcd will start empty in %s and join the running cluster as member %s. "+
					"The data in its current directory (%s) is not used again. Continue?", dataDir, me.ID, orDefaultStr(st.DataDir, auto.EtcdDataDir))
				if err := c.Confirm(prompt, "--yes"); err != nil {
					return err
				}
			}
			st.ClusterState, st.InitialCluster, st.DataDir, st.Generation = auto.EtcdStateExisting, strings.Join(initial, ","), dataDir, gen
			st.ClusterID, st.Bootstrapped = "", time.Time{}
			if err := auto.SaveEtcdState(cfg.Auto.Dir, st); err != nil {
				return err
			}
			changed, err := auto.Rerender(cfg)
			if err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("Wrote %s: initial-cluster-state existing, data directory %s.\n", strings.Join(changed, ", "), dataDir)
			out.f("Next:\n  compose up -d --force-recreate etcd\n  synha auto check   (until it shows 3 of 3 members)\n")
			return out.err
		},
	}
	cmd.Flags().BoolVar(&yes, "yes", false, "do not ask for confirmation")
	return cmd
}

func (a *app) memberResetCommand() *cobra.Command {
	var yes, patroniStopped bool
	cmd := &cobra.Command{
		Use:   "reset",
		Short: "Let this node's etcd start a new, empty etcd cluster with the other members",
		Long: "For when the etcd volumes of all three nodes were removed: after \"Going back\" before a new attempt, after " +
			"etcd lost all its data, or to start etcd over. Once a member has joined, synha seals its etcd settings so " +
			"that it never starts without its data (see etcd-state.yaml), so after the volumes are gone it refuses to " +
			"start until this command has run. It renders etcd.env for a new cluster with the configured members and the " +
			"same cluster token, and a fresh data directory. Run it on all three nodes, with every etcd container " +
			"removed, then start etcd on all three. It refuses while this node's etcd answers, and while this node's " +
			"Patroni container runs: a running Patroni would make a new cluster from its own data as soon as the empty " +
			"etcd comes up.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, self, err := a.loadAutoAny()
			if err != nil {
				return err
			}
			rt, err := auto.LoadRuntime(cfg.Auto.Dir)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), time.Minute)
			defer cancel()
			if err := refuseWhilePatroniRuns(ctx, cfg, "resetting etcd", patroniStopped); err != nil {
				return err
			}
			own := etcdgw.New(cfg.EtcdEndpoints()[:1], rt.TLS, etcdCheckTimeout)
			if d := own.StatusDetails(ctx); len(d) == 1 && d[0].Reachable {
				return fmt.Errorf("this node's etcd answers at %s (member %s): it still has its data. Reset only after the etcd "+
					"containers and volumes of all three nodes are removed; nothing was changed", d[0].Endpoint, d[0].MemberID)
			}
			st, err := auto.LoadEtcdState(cfg.Auto.Dir)
			if err != nil {
				return err
			}
			if !yes {
				in := cmd.InOrStdin()
				c := Confirmer{In: in, Out: cmd.ErrOrStderr(), Interactive: a.opts.interactive(in)}
				if err := c.Confirm(fmt.Sprintf("%s's etcd will start a NEW etcd cluster with the other two members. Do this only "+
					"when the etcd volumes of all three nodes are removed: a member that keeps its data while the others start "+
					"new cannot work with them. Continue?", self.NodeID), "--yes"); err != nil {
					return err
				}
			}
			st = auto.EtcdState{Token: st.Token, ClusterState: auto.EtcdStateNew}
			if err := auto.SaveEtcdState(cfg.Auto.Dir, st); err != nil {
				return err
			}
			changed, err := auto.Rerender(cfg)
			if err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("Reset %s's etcd state to a new cluster (token kept). Changed: %s.\n", self.NodeID, strings.Join(changed, ", "))
			out.f("When all three nodes are reset: `compose up -d --force-recreate etcd` on each, then `synha auto check` " +
				"until it shows 3 of 3 members.\n")
			return out.err
		},
	}
	cmd.Flags().BoolVar(&patroniStopped, "patroni-stopped", false, "you checked that this node's Patroni container is stopped (only used when the engine cannot be asked)")
	cmd.Flags().BoolVar(&yes, "yes", false, "do not ask for confirmation")
	return cmd
}

// refuseWhilePatroniRuns stops a command that leads to an empty etcd while
// this node's Patroni container runs. A running Patroni does not wait in the
// start guard: when etcd comes back empty it races the other Patroni for the
// lock and makes a new cluster from its own data, whichever node that is.
// stopped is the operator's --patroni-stopped: it overrides only the case
// where the engine cannot be asked, never a container seen running.
func refuseWhilePatroniRuns(ctx context.Context, cfg config.Config, what string, stopped bool) error {
	running, err := agent.LocalPatroniRunning(ctx, cfg)
	switch {
	case err != nil && !stopped:
		return fmt.Errorf("could not tell whether this node's Patroni container runs (%v); %s needs it stopped. "+
			"Stop it (`compose stop postgres`), make sure it is stopped, then run again with --patroni-stopped; "+
			"nothing was changed", err, what)
	case running:
		return fmt.Errorf("this node's Patroni container runs. Stop it first (`compose stop postgres`) on both data nodes: "+
			"a Patroni that runs when an empty etcd comes up does not wait in the start guard, it takes the lock and makes a "+
			"new cluster from its own data. Start it again (`compose start postgres`) only when the runbook says; %s was "+
			"refused, nothing was changed", what)
	}
	return nil
}

func memberOf(cfg config.Config, nodeID string) (config.Member, bool) {
	for _, m := range cfg.Auto.Members {
		if m.NodeID == nodeID {
			return m, true
		}
	}
	return config.Member{}, false
}
