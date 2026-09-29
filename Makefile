GO ?= go
export GOWORK := off
# The module cache is warm; nothing is fetched.
export GOPROXY ?= off
export GOFLAGS ?= -mod=mod

# How long each Fuzz target runs under `make fuzz`.
FUZZTIME ?= 30s

# Every command under cmd/ is built into BIN_DIR (git-ignored).
BIN_DIR ?= bin

# The container image, tagged locally only; nothing here pushes it.
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
IMAGE   ?= bflow
# The module tree the image is built from, vendored offline from the warm
# module cache so the image build fetches nothing (git-ignored and
# docker-ignored; handed to the build as the named context `modules`, and
# removed once the image is built).
DOCKER_VENDOR ?= .docker-vendor

.PHONY: all build clean test test-race test-bdk test-nocgo vet fuzz golden docker-build docker-smoke help

all: vet test

build:                 ## build every command into BIN_DIR (pure Go, no cgo)
	CGO_ENABLED=0 $(GO) build -trimpath -o $(BIN_DIR)/ ./cmd/...

clean:                 ## remove built binaries and the image build's vendor tree
	rm -rf $(BIN_DIR) $(DOCKER_VENDOR)

test:                  ## go test ./...
	$(GO) test ./...

test-race:             ## go test -race ./...
	$(GO) test -race ./...

vet:                   ## go vet ./...
	$(GO) vet ./...

# The native BSV node secp256k1 backend (build tag bdk, cgo, Linux or macOS
# on amd64 or arm64).
test-bdk:              ## go test -tags bdk ./... (native signature backend, cgo)
	$(GO) test -tags bdk ./...

# The pure-Go fallback: everything builds and passes without cgo.
test-nocgo:            ## build and test with CGO_ENABLED=0
	CGO_ENABLED=0 $(GO) build ./...
	CGO_ENABLED=0 $(GO) test ./...

# Rewrite the golden files from the current code. Review the diff: goldens
# are frozen items (design section 10).
golden:                ## rewrite goldens; a diff is a protocol change
	$(GO) test ./core/keys ./core/contract -run 'Golden|Vectors' -update

# Every Fuzz target in the module, one at a time (go test -fuzz takes one
# target per package run), each for FUZZTIME. Targets are found by name.
fuzz:                  ## run every Fuzz target for FUZZTIME each
	@set -e; \
	for pkg in $$($(GO) list ./...); do \
	  dir=$$($(GO) list -f '{{.Dir}}' $$pkg); \
	  for fn in $$(grep -ho '^func Fuzz[A-Za-z0-9_]*' $$dir/*_test.go 2>/dev/null | sed 's/^func //'); do \
	    echo ">> $$pkg $$fn ($(FUZZTIME))"; \
	    $(GO) test -run '^$$' -fuzz "^$$fn$$" -fuzztime $(FUZZTIME) $$pkg; \
	  done; \
	done

docker-build:          ## build the image offline and tag it IMAGE:VERSION and IMAGE:dev
	rm -rf $(DOCKER_VENDOR)
	$(GO) mod vendor -o $(DOCKER_VENDOR)
	docker build --build-context modules=$(DOCKER_VENDOR) \
	  -t $(IMAGE):$(VERSION) -t $(IMAGE):dev .
	rm -rf $(DOCKER_VENDOR)

# The daemons bind and dial loopback only, by design, so the smoke is one
# container: the end-to-end simulation, which must print RESULT: PASS.
docker-smoke:          ## run bflow-sim in IMAGE:dev (the last docker-build); fail unless RESULT: PASS
	@out=$$(docker run --rm $(IMAGE):dev) ; rc=$$? ; \
	printf '%s\n' "$$out" | tail -n 33 ; \
	[ $$rc -eq 0 ] && printf '%s\n' "$$out" | grep -q '^RESULT: PASS' || { echo "docker-smoke: FAILED (exit $$rc)"; exit 1; }
	@echo "docker-smoke: PASS ($(IMAGE):dev)"

help:                  ## list targets
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
