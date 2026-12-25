package cli

import (
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

func TestClusterVersionRow(t *testing.T) {
	v := func(server, cluster string) etcdgw.VersionInfo {
		return etcdgw.VersionInfo{Endpoint: "https://x:2379", Server: server, Cluster: cluster}
	}
	down := etcdgw.VersionInfo{Endpoint: "https://y:2379", Err: "connection refused"}
	for _, tc := range []struct {
		name string
		in   []etcdgw.VersionInfo
		want string
		sub  string
	}{
		{"healthy", []etcdgw.VersionInfo{v("3.5.37", "3.5.0"), v("3.5.37", "3.5.0"), v("3.5.37", "3.5.0")}, resOK, "3.5.0"},
		{"stuck at 3.0", []etcdgw.VersionInfo{v("3.5.37", "3.0.0"), v("3.5.37", "3.0.0"), v("3.5.37", "3.0.0")}, resFail, "peer certificate check"},
		{"stuck, one down", []etcdgw.VersionInfo{v("3.5.37", "3.0.0"), down, v("3.5.37", "3.0.0")}, resFail, "Detected Etcd version 3.0.0"},
		{"members disagree, lowest counts", []etcdgw.VersionInfo{v("3.5.37", "3.5.0"), v("3.5.37", "3.0.0")}, resFail, "compose logs etcd"},
		{"rolling upgrade from 3.4", []etcdgw.VersionInfo{v("3.4.30", "3.4.0"), v("3.5.37", "3.4.0")}, resOK, "not every member"},
		{"all 3.4", []etcdgw.VersionInfo{v("3.4.30", "3.4.0")}, resOK, "3.4.0"},
		{"newer cluster", []etcdgw.VersionInfo{v("3.6.1", "3.6.0")}, resOK, "3.6.0"},
		{"none answered", []etcdgw.VersionInfo{down, down}, resSkip, "no member answered"},
		{"no cluster field", []etcdgw.VersionInfo{v("3.5.37", "")}, resSkip, "no member reported"},
		{"unparsable server", []etcdgw.VersionInfo{v("weird", "3.0.0")}, resOK, "not every member"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := clusterVersionRow(tc.in)
			if got.name != "etcd cluster version" || got.result != tc.want || !strings.Contains(got.detail, tc.sub) {
				t.Errorf("row = %+v; want result %s containing %q", got, tc.want, tc.sub)
			}
		})
	}
}
