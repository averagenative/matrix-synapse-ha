BINARY  := bin/synha
PKG     := github.com/averagenative/matrix-synapse-ha
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X $(PKG)/internal/version.Version=$(VERSION) -X $(PKG)/internal/version.Commit=$(COMMIT)

.PHONY: build test integration lint vet fmt clean image image-sshd

# Container engine: whichever of podman or docker is installed (override with
# ENGINE=docker). -f is explicit because Docker does not look for Containerfile.
ENGINE ?= $(shell command -v podman >/dev/null 2>&1 && echo podman || echo docker)
AGENT_IMAGE ?= synha-agent
SSHD_IMAGE  ?= synha-sync-sshd


build:
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BINARY) ./cmd/synha

test:
	go test -race ./...

# Runs against a real container engine. Set SYNHA_TEST_ENGINE=docker or podman.
integration:
	go test -tags integration -count=1 -run Integration ./...

vet:
	go vet -tags integration ./...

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
