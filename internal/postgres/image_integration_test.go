//go:build integration

package postgres

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// A helper container must run the image the database container runs, found
// by ID. The name a container was created from can disappear (an operator
// removes the tag) or move to another Postgres version (a pull), while the
// container keeps running the old image. A live switchover once failed
// after the point of no return because the helper was started by name.
func TestIntegrationOneShotSurvivesRemovedImageName(t *testing.T) {
	h := newHarness(t)
	ctx := ctxT(t)
	id := fmt.Sprintf("synhapg-%d-%d", os.Getpid(), seq.Add(1))
	alias := "localhost/" + id + "-alias:latest"
	name, vol := id+"-img", id+"-img-data"

	// Tagging needs the image in local storage; the other tests get it as a
	// side effect of their first run, which this test cannot rely on.
	if h.cmd("image", "inspect", pgImage()).Run() != nil {
		h.run(t, "pull", "-q", pgImage())
	}
	h.run(t, "tag", pgImage(), alias)
	t.Cleanup(func() { _ = h.cmd("rmi", alias).Run() })
	h.run(t, "volume", "create", vol)
	h.run(t, "create", "--name", name, "--restart", "no",
		"-e", "POSTGRES_PASSWORD=pw", "-e", "PGDATA="+pgDataDir, "-v", vol+":"+pgDataDir, alias)
	t.Cleanup(func() {
		_ = h.cmd("rm", "-f", "-t", "0", name).Run()
		_ = h.cmd("volume", "rm", "-f", vol).Run()
	})
	mgr := New(h.eng, Options{
		Ref: engine.Ref{Name: name}, DataDir: pgDataDir, Database: testDBName,
		Superuser: "postgres", ReplicationUser: replUser, ReplicationPassword: replPass,
		StopTimeout: 60 * time.Second,
	})

	h.run(t, "start", name)
	deadline := time.Now().Add(2 * time.Minute)
	for h.cmd("exec", name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres").Run() != nil {
		if time.Now().After(deadline) {
			t.Fatalf("Postgres did not come up:\n%s", h.run(t, "logs", name))
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err := mgr.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	// The name the container was created from goes away.
	h.run(t, "rmi", alias)

	cd, err := mgr.ControlData(ctx)
	if err != nil {
		t.Fatalf("the helper container could not run once the image name was gone: %v", err)
	}
	if !cd.CleanShutdown() {
		t.Fatalf("control data after a clean stop: %+v", cd)
	}
}
