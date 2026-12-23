package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/spf13/cobra"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// `synha auto accept-store` is the operator's acknowledgement of the etcd a
// data node's agent finds now, when that is another cluster than the one it
// confirmed (etcd lost its data and was set up again, or started over) or a
// store whose leader record went backwards. Until then the agent holds the
// store as lost: Synapse and Postgres stay stopped there and no epoch is
// claimed (internal/agent/auto_store.go).

func (a *app) autoAcceptStoreCommand() *cobra.Command {
	var floor uint64
	var otherDown, registered, yes bool
	cmd := &cobra.Command{
		Use:   "accept-store",
		Short: "Acknowledge the etcd cluster that runs now (after etcd was restored or set up again)",
		Long: "Run on BOTH data nodes after etcd came back as a new or restored cluster and has quorum, while the Postgres " +
			"containers are still stopped (the runbook \"Restore after losing etcd entirely\", Start over, or a second " +
			"migration attempt). It reads the cluster ID etcd reports now, takes the epoch floor from the other data " +
			"node's agent (or --epoch-floor), and tells this node's agent to confirm that store. The agent then stops " +
			"holding the store as lost; it does not start Postgres. It refuses while the new store already holds " +
			"Patroni's initialize or leader key: a Patroni that ran when the empty etcd came up has registered a " +
			"cluster from its own data, and the guard would let it through.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, self, err := a.loadAuto(config.RoleData)
			if err != nil {
				return err
			}
			raw, err := config.Load(a.configPath)
			if err == nil && raw.Mode != config.ModeAuto {
				return errors.New("this node runs in mode manual: only an agent in mode auto confirms a store. Switch it to " +
					"automatic mode first (the step of the procedure that does), then run this")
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
			id, err := cl.ClusterID(ctx)
			if err != nil {
				return fmt.Errorf("read the cluster ID etcd reports now: %w", err)
			}
			st, err := readBootstrapState(ctx, cfg, cl)
			if err != nil {
				return err
			}
			_, _, lock, err := cl.Get(ctx, auto.PatroniLeaderKey(cfg.Auto.Cluster))
			if err != nil {
				return fmt.Errorf("read Patroni's leader key: %w", err)
			}
			if (st.initFound || lock) && !registered {
				return fmt.Errorf("the etcd that runs now already holds a Patroni cluster (initialize %q, leader key %v). If a "+
					"Patroni ran when this etcd came up empty, it registered a cluster from its own data, which need not be the "+
					"newest: stop Postgres on both data nodes and follow \"What can go wrong\" in the runbook. Only if you "+
					"restored it on purpose on the other data node already, run again with --cluster-registered; nothing was "+
					"changed", st.initialized, lock)
			}
			if !cmd.Flags().Changed("epoch-floor") {
				other := askOtherDataNode(ctx, cfg)
				switch {
				case other.known:
					floor = other.epoch
				case !otherDown:
					return fmt.Errorf("could not ask %s for its epoch (%s: %v), which the next epoch claimed here must exceed. "+
						"Give it with --epoch-floor (the epoch `synha status` shows on %s), or, only if %s is down for "+
						"certain, run again with --other-node-down; nothing was changed", other.node, other.address, other.err,
						other.node, other.node)
				}
			}
			var rep agent.StatusReport
			prev := "(unknown)"
			if err := a.call(ctx, http.MethodGet, agent.RouteStatus, statusTimeout, nil, &rep); err == nil && rep.Auto != nil {
				prev = orDefaultStr(rep.Auto.EtcdClusterID, "none yet")
			}
			if !yes {
				in := cmd.InOrStdin()
				c := Confirmer{In: in, Out: cmd.ErrOrStderr(), Interactive: a.opts.interactive(in)}
				if err := c.Confirm(fmt.Sprintf("etcd reports cluster %d now; %s's agent confirmed %s before. Acknowledge %d as "+
					"this cluster's coordination store, with the epoch floor %d? Do this only when etcd was restored or set up "+
					"again on purpose and the Postgres containers of both data nodes are stopped.", id, self.NodeID, prev, id,
					floor), "--yes"); err != nil {
					return err
				}
			}
			var res agent.AcceptStoreResult
			if err := a.operation(cmd, agent.RouteAcceptStore, agent.AcceptStoreRequest{
				ClusterID: strconv.FormatUint(id, 10), EpochFloor: floor,
			}, &res); err != nil {
				return err
			}
			out := &printer{w: cmd.OutOrStdout()}
			out.f("%s's agent confirmed etcd cluster %s", self.NodeID, res.ClusterID)
			if res.PreviousClusterID != "" && res.PreviousClusterID != res.ClusterID {
				out.f(" (before: %s)", res.PreviousClusterID)
			}
			out.f(", epoch floor %d.\n", res.EpochFloor)
			if res.WasLost != "" {
				out.f("It no longer holds the store as lost (%s).\n", res.WasLost)
			}
			if res.Message != "" {
				out.f("%s\n", res.Message)
			}
			if res.PostgresHeldDown {
				out.f("The agent had stopped the Postgres container and does not start it: start it when the runbook says " +
					"(`compose start postgres`).\n")
			}
			return out.err
		},
	}
	cmd.Flags().Uint64Var(&floor, "epoch-floor", 0, "the highest epoch the other data node knows (default: ask its agent)")
	cmd.Flags().BoolVar(&otherDown, "other-node-down", false, "go on with this node's own floor when the other data node cannot be asked; only when it is down for certain")
	cmd.Flags().BoolVar(&registered, "cluster-registered", false, "go on although the new etcd already holds a Patroni cluster, which you restored on purpose")
	cmd.Flags().BoolVar(&yes, "yes", false, "do not ask for confirmation")
	return cmd
}

// localStoreLost asks this node's agent whether it holds the store as lost.
// "" with no error means it does not; an error means it could not be asked.
func (a *app) localStoreLost(ctx context.Context) (string, error) {
	var rep agent.StatusReport
	if err := a.call(ctx, http.MethodGet, agent.RouteStatus, statusTimeout, nil, &rep); err != nil {
		return "", err
	}
	if rep.Auto == nil {
		return "", nil
	}
	return rep.Auto.StoreLost, nil
}
