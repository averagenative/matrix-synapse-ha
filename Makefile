BINARY  := bin/synha
PKG     := github.com/averagenative/matrix-synapse-ha
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X $(PKG)/internal/version.Version=$(VERSION) -X $(PKG)/internal/version.Commit=$(COMMIT)

.PHONY: build test integration lint vet fmt clean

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

clean:
	rm -rf bin dist
