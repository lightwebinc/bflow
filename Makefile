GO ?= go
export GOWORK := off
# The module cache is warm; nothing is fetched.
export GOPROXY ?= off
export GOFLAGS ?= -mod=mod

# How long each Fuzz target runs under `make fuzz`.
FUZZTIME ?= 30s

.PHONY: all test test-race test-bdk test-nocgo vet fuzz golden

all: vet test

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

# The native BSV node secp256k1 backend (build tag bdk, cgo, Linux or macOS
# on amd64 or arm64).
test-bdk:
	$(GO) test -tags bdk ./...

# The pure-Go fallback: everything builds and passes without cgo.
test-nocgo:
	CGO_ENABLED=0 $(GO) build ./...
	CGO_ENABLED=0 $(GO) test ./...

# Rewrite the golden files from the current code. Review the diff: goldens
# are frozen items (design section 10).
golden:
	$(GO) test ./core/keys ./core/contract -run 'Golden|Vectors' -update

# Every Fuzz target in the module, one at a time (go test -fuzz takes one
# target per package run), each for FUZZTIME. Targets are found by name.
fuzz:
	@set -e; \
	for pkg in $$($(GO) list ./...); do \
	  dir=$$($(GO) list -f '{{.Dir}}' $$pkg); \
	  for fn in $$(grep -ho '^func Fuzz[A-Za-z0-9_]*' $$dir/*_test.go 2>/dev/null | sed 's/^func //'); do \
	    echo ">> $$pkg $$fn ($(FUZZTIME))"; \
	    $(GO) test -run '^$$' -fuzz "^$$fn$$" -fuzztime $(FUZZTIME) $$pkg; \
	  done; \
	done
