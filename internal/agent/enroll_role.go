package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// EnsureRewindRole creates the pg_rewind role in a Postgres that is already
// running on this node, which is the migration of a manual-mode leader: Patroni
// creates the role itself only when it runs initdb, so on existing data it has
// to exist before Patroni starts. It returns false with a reason, and no error,
// when there is nothing to do yet: no engine, no Postgres container, or one
// that is not running (a new cluster, where Patroni creates every role).
func EnsureRewindRole(ctx context.Context, cfg config.Config, s auto.Secrets) (bool, string, error) {
	eng, err := engine.Discover(ctx, cfg.Runtime.Engine, cfg.Runtime.Socket)
	if err != nil {
		return false, "no container engine reachable: " + err.Error(), nil
	}
	ref := engine.Ref{Name: cfg.Postgres.Container, Label: cfg.Postgres.Label}
	c, err := eng.Find(ctx, ref)
	switch {
	case errors.Is(err, engine.ErrNotFound):
		return false, "the Postgres container does not exist yet", nil
	case err != nil:
		return false, "", err
	case !c.Running:
		return false, "the Postgres container is not running", nil
	}
	pg := postgres.New(eng, postgres.Options{
		Ref: ref, DataDir: cfg.Postgres.DataDir, Database: cfg.Postgres.Database,
		Superuser: cfg.Postgres.Superuser, ReplicationUser: cfg.Postgres.ReplicationUser,
		ReplicationPassword: s.ReplicationPassword,
	})
	defer closePostgres(pg)
	if err := pg.EnsureRewindRole(ctx, s.RewindUser, s.RewindPassword); err != nil {
		if strings.Contains(err.Error(), "read-only") {
			return false, "this Postgres is a replica", nil
		}
		return false, "", fmt.Errorf("create the rewind role: %w", err)
	}
	return true, "", nil
}
