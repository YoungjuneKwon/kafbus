# ai-bus gateway and kafbus CLI
#
#   make build          build both binaries for the host platform into bin/
#   make test           run the full test suite (unit + end-to-end with kfake)
#   make sandbox-test   run the container based sandbox test (skips with 77)
#   make dist           build the release binaries into dist/ with checksums
#   make fmt vet        formatting and static checks
#   make clean          remove build output

GO            ?= go
VERSION       ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT        ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS       := -s -w \
                 -X github.com/YoungjuneKwon/kafbus/internal/buildinfo.Version=$(VERSION) \
                 -X github.com/YoungjuneKwon/kafbus/internal/buildinfo.Commit=$(COMMIT) \
                 -X github.com/YoungjuneKwon/kafbus/internal/buildinfo.Date=$(BUILD_DATE)
BIN_DIR       := bin
DIST_DIR      := dist

.PHONY: all build test test-v sandbox-test dist fmt vet tidy clean help

all: build

build:
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/kafbus ./cmd/kafbus
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/ai-bus-gateway ./cmd/ai-bus-gateway
	@echo "built $(BIN_DIR)/kafbus and $(BIN_DIR)/ai-bus-gateway ($(VERSION))"

test:
	$(GO) test ./...

test-v:
	$(GO) test -v ./...

sandbox-test: build
	./tests/sandbox/run_sandbox_test.sh

dist:
	VERSION=$(VERSION) COMMIT=$(COMMIT) BUILD_DATE=$(BUILD_DATE) ./scripts/release.sh

fmt:
	$(GO) fmt ./...

vet:
	$(GO) vet ./...

tidy:
	$(GO) mod tidy

clean:
	rm -rf $(BIN_DIR) $(DIST_DIR)

help:
	@sed -n '2,12p' Makefile
