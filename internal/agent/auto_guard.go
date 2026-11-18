package agent

import (
	"context"
	"fmt"
	"net/http"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
)

// --- control and peer API guards ----------------------------------------------

// autoControlHandler refuses manual mode's operations in auto and witness
// modes and passes everything else (status, and any auto-mode routes) on.
func (a *Agent) autoControlHandler(next http.Handler) http.Handler {
	refusals := a.autoRefusals()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, manual := refusals[r.URL.Path]; manual && r.Method == http.MethodPost {
			err := a.refuseInAutoMode(r.URL.Path)
			api.WriteError(w, httpStatus(err), err.Error())
			return
		}
		next.ServeHTTP(w, r)
	})
}

// refuseInAutoMode is the refusal of the manual-mode operation served on
// route, in auto and witness modes; nil in manual mode. Nothing is changed.
func (a *Agent) refuseInAutoMode(route string) error {
	if a.am == nil {
		return nil
	}
	if msg, ok := a.autoRefusals()[route]; ok {
		return refuse("%s", msg)
	}
	return refuse("this node runs in %s mode, where this operation does not apply", a.cfg.Mode)
}

// autoRefusals are the refusals of the manual operations, by control route.
func (a *Agent) autoRefusals() map[string]string {
	if a.am.witness {
		const w = "this node is the witness of an automatic-mode cluster: it runs no Synapse or Postgres, so `synha %s` does not apply"
		return map[string]string{
			RouteInit: fmt.Sprintf(w+"; set it up with `synha witness init`", "init"), RouteJoin: fmt.Sprintf(w+"; set it up with `synha witness init`", "join"),
			RouteSwitchover: fmt.Sprintf(w, "switchover"), RoutePromote: fmt.Sprintf(w, "promote"),
			RouteRejoin: fmt.Sprintf(w, "rejoin"), RouteStart: fmt.Sprintf(w, "start"),
		}
	}
	const p = "this node runs in auto mode; "
	return map[string]string{
		RouteInit: p + "`synha init` sets up a manual-mode cluster. Set up the first data node of an automatic-mode cluster with `synha auto init`",
		RouteJoin: p + "`synha join` joins a manual-mode cluster. Enroll the second data node with `synha auto join`",
		RouteSwitchover: p + "Patroni decides which node leads, and the manual-mode switchover does not apply. " +
			"The auto-mode switchover is not available in this version",
		RoutePromote: p + "Synapse runs only on the node that holds Patroni's leader lock, and the manual-mode promote does not apply. " +
			"The auto-mode promote (a Patroni failover) is not available in this version",
		RouteRejoin: p + "Patroni rejoins a former leader as a replica by itself, and the manual-mode rejoin does not apply",
		RouteStart: p + "Synapse starts only on the node that holds Patroni's leader lock, with its epoch confirmed in the store; " +
			"it cannot be forced",
	}
}

// autoPeerNode is the api.Node of a data node in auto mode: it reports state
// and refuses manual mode's demotion.
type autoPeerNode struct{ a *Agent }

func (n autoPeerNode) State(ctx context.Context) (api.NodeState, error) { return n.a.State(ctx) }

func (n autoPeerNode) Demote(context.Context, api.DemoteRequest) (api.NodeState, error) {
	return api.NodeState{}, refuse("this node runs in auto mode, where Patroni decides leadership; it does not take manual-mode demotions")
}

// autoPeerHandler is the peer API in auto mode: state, enrolment, and
// refusals for manual mode's peer operations.
func (a *Agent) autoPeerHandler(token string) *api.Server {
	srv := api.NewPeerHandler(token, autoPeerNode{a})
	refused := func(what string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			api.WriteError(w, http.StatusConflict, "this node runs in auto mode; it does not take manual-mode "+what)
		})
	}
	srv.Handle("POST /v1/join", refused("joins"))
	srv.Handle("POST /v1/switchover/promote", refused("switchovers"))
	if !a.am.witness {
		srv.Handle("POST "+api.RouteEnroll, http.HandlerFunc(a.serveEnroll))
	}
	return srv
}
