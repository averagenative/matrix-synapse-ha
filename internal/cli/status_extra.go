package cli

import (
	"context"
	"os"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// statusExtraTimeout bounds the checks `synha status` adds in automatic
// mode, so that status stays quick when etcd is slow.
var statusExtraTimeout = 4 * time.Second

// Warning keys of the findings status adds; they are not the agent's.
const (
	wkCert = "cli-certificate"
	wkEtcd = "cli-etcd"
	wkSlot = "cli-slot"
)

// addAutoHealth adds to an automatic-mode status report what the agent does
// not watch: certificates close to expiry, etcd alarms and database size, and
// replication slots that were invalidated or hold a lot of WAL. An alarm or
// an invalidated slot makes the report unhealthy. It reads this node's files
// and etcd directly, like `synha auto check`, and changes nothing.
func (a *app) addAutoHealth(ctx context.Context, rep *agent.StatusReport) {
	if rep.Auto == nil {
		return
	}
	cfg, err := config.Load(a.configPath)
	if err != nil {
		return
	}
	now := time.Now()
	warn := func(key, msg string) {
		rep.Warnings = append(rep.Warnings, agent.Warning{Key: key, Message: msg, Since: now})
	}
	problem := func(msg string) {
		rep.Problems = append(rep.Problems, msg)
		rep.Healthy = false
	}

	for _, f := range []string{auto.FileCert, auto.FileCACert} {
		b, err := os.ReadFile(auto.Path(cfg.Auto.Dir, f))
		if err != nil {
			continue
		}
		cert, err := auto.ParseCert(b)
		if err != nil {
			continue
		}
		if e := auto.Expiring(f, cert, now); !e.OK || e.Warn {
			warn(wkCert, "certificate: "+e.Detail)
		}
	}

	rt, err := auto.LoadRuntime(cfg.Auto.Dir)
	if err != nil {
		return // the agent reports missing material itself
	}
	ctx, cancel := context.WithTimeout(ctx, statusExtraTimeout)
	defer cancel()
	cl := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, statusExtraTimeout/2)
	details := cl.StatusDetails(ctx)
	for _, row := range etcdStorageRows(ctx, cl, details) {
		switch row.result {
		case resFail:
			if row.name == "etcd alarms" {
				problem(row.detail)
			} else {
				warn(wkEtcd, row.name+": "+row.detail)
			}
		case resWarn:
			warn(wkEtcd, row.name+": "+row.detail)
		}
	}

	if row := clusterVersionRow(cl.ClusterVersions(ctx)); row.result == resFail {
		problem(row.name + ": " + row.detail)
	}

	var slots []postgres.Slot
	for _, s := range rep.Node.Postgres.Slots {
		slots = append(slots, postgres.Slot{Name: s.Name, Active: s.Active, WALStatus: s.WALStatus, RetainedBytes: s.RetainedBytes})
	}
	for _, is := range assessSlots(slots, cfg.Replication.MaxSlotWALKeepSize) {
		if is.fail {
			problem(is.text)
		} else {
			warn(wkSlot, is.text)
		}
	}
}
