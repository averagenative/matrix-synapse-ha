BINARY  := bin/synha
PKG     := github.com/averagenative/matrix-synapse-ha
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X $(PKG)/internal/version.Version=$(VERSION) -X $(PKG)/internal/version.Commit=$(COMMIT)

.PHONY: build test integration e2e e2e-auto e2e-auto-degraded e2e-auto-migration e2e-upgrade lint vet fmt clean image image-sshd image-patroni

# Container engine: whichever of podman or docker is installed (override with
# ENGINE=docker). -f is explicit because Docker does not look for Containerfile.
ENGINE ?= $(shell command -v podman >/dev/null 2>&1 && echo podman || echo docker)
# The names compose.yaml uses by default. The localhost/ prefix is explicit
# because Docker, unlike Podman, does not add it: with a bare name the image
# would be tagged synha-agent:latest and compose would try to pull
# localhost/synha-agent:latest from a registry.
AGENT_IMAGE ?= localhost/synha-agent
SSHD_IMAGE  ?= localhost/synha-sync-sshd
# Patroni on top of a Postgres image: by default the one deploy/compose uses.
# Use the image (and so the major version) of your existing data directory.
PATRONI_IMAGE ?= localhost/synha-postgres-patroni:latest
BASE_IMAGE    ?= docker.io/library/postgres:17-alpine
# Empty: the PATRONI_VERSION default of the Containerfile. The canary workflow sets it.
PATRONI_VERSION ?=


build:
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BINARY) ./cmd/synha

# -short skips the model checker's searches in internal/serve (the TestModel*
# searches and the scenarios' explorations): under -race on a CI runner they
# do not finish within go test's 10 minutes. Run them on purpose, under a
# memory cap: go test ./internal/serve/ (without -short).
test:
	go test -race -short ./...

# Runs against a real container engine. Set SYNHA_TEST_ENGINE=docker or podman.
integration:
	go test -tags integration -count=1 -v -run Integration ./...

# End to end: two complete nodes (Synapse, Postgres, agent, sidecar) from
# deploy/compose on this host's engine; see test/e2e. Builds the images first.
# The automatic-mode suite has its own target.
E2E_TIMEOUT ?= 40m
e2e: image image-sshd
	SYNHA_TEST_ENGINE=$(ENGINE) go test -tags e2e -count=1 -timeout $(E2E_TIMEOUT) -v -run E2E -skip E2EAuto ./test/e2e/

# End to end in automatic mode: two data sites and a witness from
# deploy/compose/auto (see test/e2e/auto_e2e_test.go). On a development
# machine run it through test/tools/guarded-run.sh. SYNHA_E2E_SCENARIOS=Name,Name
# runs a subset.
E2E_AUTO_TIMEOUT ?= 60m
e2e-auto: image image-sshd image-patroni
	SYNHA_TEST_ENGINE=$(ENGINE) go test -tags e2e -count=1 -timeout $(E2E_AUTO_TIMEOUT) -v -run E2EAuto -skip 'E2EAutoDegraded|E2EAutoMigration' ./test/e2e/

# Degraded and repair scenarios of automatic mode (test/e2e/auto_degraded_e2e_test.go):
# a member without its data, a replica that cannot catch up, etcd out of space,
# a frozen site, a slow link and the loss of all of etcd, each repaired as
# docs/auto-runbooks.md says. Its own bring-up; run it through
# test/tools/guarded-run.sh. SYNHA_E2E_SCENARIOS=Name,Name runs a subset.
E2E_AUTO_DEGRADED_TIMEOUT ?= 90m
e2e-auto-degraded: image image-sshd image-patroni
	SYNHA_TEST_ENGINE=$(ENGINE) go test -tags e2e -count=1 -timeout $(E2E_AUTO_DEGRADED_TIMEOUT) -v -run E2EAutoDegraded ./test/e2e/

# Moving a manual-mode cluster to automatic mode and back, as the README of
# deploy/compose/auto says (test/e2e/auto_migration_e2e_test.go). Its own
# bring-up (a manual pair, then a witness); run it through
# test/tools/guarded-run.sh.
E2E_AUTO_MIGRATION_TIMEOUT ?= 60m
e2e-auto-migration: image image-sshd image-patroni
	SYNHA_TEST_ENGINE=$(ENGINE) go test -tags e2e -count=1 -timeout $(E2E_AUTO_MIGRATION_TIMEOUT) -v -run E2EAutoMigration ./test/e2e/

# The rehearsal of a manual-mode upgrade of live nodes from UPGRADE_FROM to
# UPGRADE_TO (test/e2e/upgrade_e2e_test.go), on the compose file the live
# nodes run. The images are built from `git archive` of each commit, so
# uncommitted changes are not in them; run it through test/tools/guarded-run.sh.
UPGRADE_FROM ?= 2342a78
UPGRADE_TO   ?= HEAD
E2E_UPGRADE_TIMEOUT ?= 70m
e2e-upgrade:
	set -e; vars=$$(test/e2e/testdata/upgrade/build-images.sh $(ENGINE) $(UPGRADE_FROM) $(UPGRADE_TO)); \
	echo "$$vars"; \
	env $$vars SYNHA_TEST_ENGINE=$(ENGINE) go test -tags e2e -count=1 -timeout $(E2E_UPGRADE_TIMEOUT) -v -run E2EUpgradeRehearsal ./test/e2e/

vet:
	go vet -tags "integration e2e" ./...

lint: vet
	golangci-lint run

fmt:
	gofmt -s -w .

image:
	$(ENGINE) build -f deploy/images/agent/Containerfile \
		--build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) \
		-t $(AGENT_IMAGE) .

image-sshd:
	$(ENGINE) build -f deploy/images/sync-sshd/Containerfile \
		-t $(SSHD_IMAGE) deploy/images/sync-sshd

image-patroni:
	$(ENGINE) build -f deploy/images/postgres-patroni/Containerfile \
		--build-arg BASE_IMAGE=$(BASE_IMAGE) \
		$(if $(PATRONI_VERSION),--build-arg PATRONI_VERSION=$(PATRONI_VERSION)) \
		-t $(PATRONI_IMAGE) deploy/images/postgres-patroni

clean:
	rm -rf bin dist
