// Package e2e holds the end-to-end tests: two complete synha nodes
// (Synapse, Postgres, the agent and the sync sidecar each) on one host and
// one container engine, built from the shipped deploy/compose/compose.yaml
// and driven through the shipped synha wrapper, exactly as an operator
// would.
//
// The tests are behind the e2e build tag and need a container engine and
// the agent and sidecar images:
//
//	make e2e
//
// See e2e_test.go for the scenarios and harness_test.go for the topology.
package e2e
