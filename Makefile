BINARY  := bin/synha
PKG     := github.com/averagenative/matrix-synapse-ha
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
LDFLAGS := -s -w -X $(PKG)/internal/version.Version=$(VERSION) -X $(PKG)/internal/version.Commit=$(COMMIT)

.PHONY: build test lint vet fmt clean

build:
	CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BINARY) ./cmd/synha

test:
	go test -race ./...

vet:
	go vet ./...

lint: vet
	golangci-lint run

fmt:
	gofmt -s -w .

clean:
	rm -rf bin dist
