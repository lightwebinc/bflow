# syntax=docker/dockerfile:1.28.0@sha256:bb22d9815c728170f72750f4e5b0d672e06176142e1d602c7e66c050100b7e5b
#
# Multi-stage Dockerfile for bflow. Produces every command under cmd/ as a
# static binary in /usr/local/bin on a distroless nonroot base. The default
# command is the end-to-end simulation:
#
#   docker run --rm ghcr.io/lightwebinc/bflow:<tag>                  # bflow-sim, prints RESULT: PASS
#   docker run --rm ghcr.io/lightwebinc/bflow:<tag> bflow-payee -h   # any other command by name
#
# Modules come from the public Go module proxy; every dependency, bcommon
# included, is published there.
#
# Signature backend. The image is the pure-Go build (CGO_ENABLED=0). The
# native libsecp256k1 backend (-tags bdk) needs cgo and a libc base, and is
# not built into this image.
#
# Loopback only. Every bflow listener and client refuses anything but a
# loopback IP literal, by design, so nothing is EXPOSEd: a container's
# daemons talk to each other inside one network namespace (one container, or
# containers joined with --network container:<name>). See docs/examples.md.

# The builder runs on the build machine's own platform and cross-compiles to
# the target's, so an arm64 image needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine@sha256:d200d2dd76b03a99b52651fd1325aff7dcd35422c35c01bac56571b0507f3deb AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /src
ENV GOWORK=off GOTOOLCHAIN=local

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
ARG TARGETOS=linux
ARG TARGETARCH=amd64
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eux; \
    mkdir -p /out; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} GOFLAGS=-mod=readonly \
      go build -trimpath -buildvcs=false -ldflags "-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static:nonroot@sha256:18f4cc26c9ffa7f20a359298be7deadac5c607c8e03a02b8119f1a5fc2f82c99
ARG VERSION=dev
LABEL org.opencontainers.image.title="bflow" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.licenses="Apache-2.0"
USER nonroot:nonroot
COPY --from=builder /out/ /usr/local/bin/

# The licenses travel with the image. The binaries are statically linked, so
# they contain the code of every module in LICENSE-THIRD-PARTY and none of
# their license files; go-sdk's license requires its text to reach the
# recipient of any copy.
COPY LICENSE NOTICE LICENSE-THIRD-PARTY /usr/share/doc/bflow/
WORKDIR /tmp
# The daemons shut down cleanly on an interrupt (state files are written
# atomically after every step either way).
STOPSIGNAL SIGINT
CMD ["/usr/local/bin/bflow-sim"]
