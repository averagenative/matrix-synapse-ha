package cli

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// The row "etcd cluster version". etcd's cluster version is the lowest server
// version the etcd leader could read from the members. When the leader cannot
// reach a member on the peer port, it cannot read that member's /version, and
// the cluster version stays at 3.0 although every member runs 3.5 and the
// cluster has quorum (the member's own outbound streams are enough for quorum).
// Patroni then refuses to start: "Detected Etcd version 3.0.0 is lower than
// 3.1.0".

// etcdClusterVersionMin is the cluster version a healthy cluster of 3.5
// members reports.
var etcdClusterVersionMin = [2]int{3, 5}

// majorMinor reads "3.5.37" (or "3.5") as 3, 5.
func majorMinor(v string) ([2]int, bool) {
	parts := strings.SplitN(strings.TrimSpace(v), ".", 3)
	if len(parts) < 2 {
		return [2]int{}, false
	}
	a, err1 := strconv.Atoi(parts[0])
	b, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return [2]int{}, false
	}
	return [2]int{a, b}, true
}

func versionLess(a, b [2]int) bool { return a[0] < b[0] || (a[0] == b[0] && a[1] < b[1]) }

// clusterVersionRow fails when the cluster version is below 3.5 while every
// member that answers runs a 3.5 server, which is a member the others cannot
// reach (a rolling upgrade from 3.4 never shows this: its members still run
// 3.4).
func clusterVersionRow(vs []etcdgw.VersionInfo) checkRow {
	const name = "etcd cluster version"
	var (
		clusterAt   string
		cluster     [2]int
		haveCluster bool
		serversOK   = true
		answered    int
		serverList  []string
	)
	for _, v := range vs {
		if v.Err != "" {
			continue
		}
		answered++
		if sv, ok := majorMinor(v.Server); ok {
			serverList = append(serverList, v.Server)
			if versionLess(sv, etcdClusterVersionMin) {
				serversOK = false
			}
		} else {
			serversOK = false
		}
		if cv, ok := majorMinor(v.Cluster); ok && (!haveCluster || versionLess(cv, cluster)) {
			cluster, haveCluster, clusterAt = cv, true, v.Cluster
		}
	}
	switch {
	case answered == 0:
		return checkRow{name, resSkip, "no member answered GET /version"}
	case !haveCluster:
		return checkRow{name, resSkip, "no member reported a cluster version"}
	case !versionLess(cluster, etcdClusterVersionMin):
		return checkRow{name, resOK, fmt.Sprintf("etcd's cluster version is %s", clusterAt)}
	case !serversOK:
		return checkRow{name, resOK, fmt.Sprintf("etcd's cluster version is %s, below %d.%d, but not every member runs 3.5 or later: "+
			"the version rises when the last member is upgraded", clusterAt, etcdClusterVersionMin[0], etcdClusterVersionMin[1])}
	}
	return checkRow{name, resFail, fmt.Sprintf("etcd's cluster version is %s, but the members run %s. Patroni refuses to start on it "+
		"(\"Detected Etcd version %s is lower than 3.1.0\"). The etcd leader could not read the version of at least one member, "+
		"which usually means that member cannot be reached by its peers on the peer port: a firewall blocks it, or the peers' "+
		"source address is rewritten (NAT, or a VPN node that masquerades the traffic it forwards) so the peer certificate check "+
		"fails. Look in that member's etcd log (`compose logs etcd`) for \"rejected connection\" and \"does not match any of DNSNames\" "+
		"or \"i/o timeout\" lines that name a peer address, and in the leader's log for \"failed to get version\". See "+
		"\"etcd's cluster version stays at 3.0\" in docs/failure-modes.md", clusterAt, strings.Join(serverList, ", "), clusterAt)}
}
