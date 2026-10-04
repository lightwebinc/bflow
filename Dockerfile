# syntax=docker/dockerfile:1.27.1@sha256:4edf897a3ffa55b89f906fc8cc78afdb3f1834cc9c7083565e611a8a7d5fe99e
#
# Multi-stage Dockerfile for bflow. Produces every command under cmd/ as a
# static binary in /usr/local/bin on a distroless nonroot base. The default
# command is the end-to-end simulation:
#
#   docker run --rm bflow:dev                      # bflow-sim, prints RESULT: PASS
#   docker run --rm bflow:dev bflow-payee -h       # any other command by name
#
# The builder is pinned by digest and is a later toolchain than go.mod's
# floor, as in the sibling repositories.
#
# Modules. `make docker-build` vendors the module tree offline from the local
# module cache and hands it to this build as the named context `modules`, so
# the build fetches nothing. A plain `docker build .` leaves that stage
# empty and downloads the modules from the proxy instead.
#
# Signature backend. The image is the pure-Go build (CGO_ENABLED=0, the
# default here). The native libsecp256k1 backend (-tags bdk) needs cgo and a
# libc base, and is not built into this image.
#
# Loopback only. Every bflow listener and client refuses anything but a
# loopback IP literal, by design, so nothing is EXPOSEd: a container's
# daemons talk to each other inside one network namespace (one container, or
# containers joined with --network container:<name>). See docs/examples.md.

FROM scratch AS modules

FROM golang:1.27-alpine@sha256:cf6fca6641884b8433441b2b0652976f975e1d0fdd26d177eaaf8596087f3125 AS builder
WORKDIR /src
COPY . .
COPY --from=modules / /src/vendor/
ARG CGO_ENABLED=0
ARG TARGETOS=linux
ARG TARGETARCH=amd64
ENV GOWORK=off GOTOOLCHAIN=local
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    if [ -f vendor/modules.txt ]; then mod=vendor; else mod=readonly; go mod download; fi; \
    mkdir -p /out/bin /out/licenses; \
    CGO_ENABLED=${CGO_ENABLED} GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
      go build -mod=$mod -trimpath -buildvcs=false -ldflags "-s -w" \
        -o /out/bin/ ./cmd/...; \
    for m in $(go list -mod=$mod -deps -f '{{with .Module}}{{if not .Main}}{{.Path}}{{end}}{{end}}' ./cmd/... | sort -u); do \
      if [ "$mod" = vendor ]; then d=vendor/$m; else d=$(go list -mod=$mod -m -f '{{.Dir}}' "$m"); fi; \
      mkdir -p "/out/licenses/$m"; \
      cp "$d"/LICENSE* "$d"/NOTICE* "$d"/COPYING* "/out/licenses/$m/" 2>/dev/null || true; \
      ls "/out/licenses/$m" | grep -q . || { echo "no licence file for $m" >&2; exit 1; }; \
    done

FROM gcr.io/distroless/static:nonroot@sha256:1c2c046bc09ed40fad370b599a0b1ae7987f55b01e247cf27a7c27cd97e5bbc7
USER nonroot:nonroot
COPY --from=builder /out/bin/ /usr/local/bin/

# The licences travel with the image. The binaries are statically linked, so
# they contain the code of every module listed under third-party/ and none
# of their licence files; go-sdk's licence requires its text to reach the
# recipient of any copy.
COPY LICENSE /usr/share/doc/bflow/
COPY --from=builder /out/licenses/ /usr/share/doc/bflow/third-party/
WORKDIR /tmp
# The daemons shut down cleanly on an interrupt (state files are written
# atomically after every step either way).
STOPSIGNAL SIGINT
CMD ["/usr/local/bin/bflow-sim"]
