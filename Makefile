BINARY  := bin/synha
PKG     := github.com/averagenative/matrix-synapse-ha
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X $(PKG)/internal/version.Version=$(VERSION) -X $(PKG)/internal/version.Commit=$(COMMIT)

.PHONY: build test integration e2e lint vet fmt clean image image-sshd

# Container engine: whichever of podman or docker is installed (override with
# ENGINE=docker). -f is explicit because Docker does not look for Containerfile.
ENGINE ?= $(shell command -v podman >/dev/null 2>&1 && echo podman || echo docker)
# The names compose.yaml uses by default. The localhost/ prefix is explicit
# because Docker, unlike Podman, does not add it: with a bare name the image
# would be tagged synha-agent:latest and compose would try to pull
# localhost/synha-agent:latest from a registry.
AGENT_IMAGE ?= localhost/synha-agent
SSHD_IMAGE  ?= localhost/synha-sync-sshd


build:
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BINARY) ./cmd/synha

test:
	go test -race ./...

# Runs against a real container engine. Set SYNHA_TEST_ENGINE=docker or podman.
integration:
	go test -tags integration -count=1 -run Integration ./...

# End to end: two complete nodes (Synapse, Postgres, agent, sidecar) from
# deploy/compose on this host's engine; see test/e2e. Builds the images first.
E2E_TIMEOUT ?= 40m
e2e: image image-sshd
	SYNHA_TEST_ENGINE=$(ENGINE) go test -tags e2e -count=1 -timeout $(E2E_TIMEOUT) -v -run E2E ./test/e2e/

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

clean:
	rm -rf bin dist
