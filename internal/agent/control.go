package agent

import (
	"context"
	"errors"
	"net/http"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
)

// Control routes, served on the local Unix socket without a token.
const (
	RouteStatus     = "/v1/ctl/status"
	RouteInit       = "/v1/ctl/init"
	RouteJoin       = "/v1/ctl/join"
	RouteSwitchover = "/v1/ctl/switchover"
	RoutePromote    = "/v1/ctl/promote"
	RouteRejoin     = "/v1/ctl/rejoin"
	RouteStart      = "/v1/ctl/start"
	// RouteAcceptStore acknowledges the coordination store etcd holds now,
	// after a restore (auto mode, AcceptStore).
	RouteAcceptStore = "/v1/ctl/auto/accept-store"
)

// ControlHandler serves the control API that operator commands use.
// Operation requests block until the operation is done; progress is in the
// agent log. An operation keeps running if the client disconnects, so a
// cancelled command never leaves a step half done.
func (a *Agent) ControlHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+RouteStatus, func(w http.ResponseWriter, r *http.Request) {
		api.WriteJSON(w, http.StatusOK, a.Status(r.Context()))
	})
	mux.Handle("POST "+RouteInit, operation(a.Init))
	mux.Handle("POST "+RouteJoin, operation(a.Join))
	mux.Handle("POST "+RouteSwitchover, operation(a.Switchover))
	mux.Handle("POST "+RoutePromote, operation(a.Promote))
	mux.Handle("POST "+RouteRejoin, operation(a.Rejoin))
	mux.Handle("POST "+RouteStart, operation(a.Start))
	mux.Handle("POST "+RouteAcceptStore, operation(a.AcceptStore))
	return mux
}

func operation[Req, Res any](fn func(context.Context, Req) (Res, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req Req
		if !api.DecodeJSON(w, r, &req) {
			return
		}
		res, err := fn(context.WithoutCancel(r.Context()), req)
		var ce *ConfirmationRequiredError
		switch {
		case errors.As(err, &ce):
			api.WriteErrorCode(w, StatusConfirmationRequired, ce.Field, ce.Prompt)
			return
		case err != nil:
			api.WriteError(w, httpStatus(err), err.Error())
			return
		}
		api.WriteJSON(w, http.StatusOK, res)
	})
}
