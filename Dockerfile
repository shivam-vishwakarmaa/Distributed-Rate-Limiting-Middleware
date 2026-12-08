# syntax=docker/dockerfile:1.7

# ---- build ----------------------------------------------------------------
# Pinned by minor version so a rebuild is reproducible; bump deliberately.
FROM golang:1.27-alpine AS builder

WORKDIR /src

# Dependencies first: this layer is cached until go.mod/go.sum actually change,
# so ordinary source edits do not re-download the module graph.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .

ARG VERSION=dev
# CGO off produces a static binary that runs on scratch/distroless with no
# libc. -trimpath keeps build paths out of the binary; -s -w drop the symbol
# and DWARF tables.
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags="-s -w -X main.version=${VERSION}" \
      -o /out/rate-limiter ./cmd/server && \
    CGO_ENABLED=0 GOOS=linux go build \
      -trimpath -ldflags="-s -w" \
      -o /out/demo-backend ./demo/backend

# ---- test -----------------------------------------------------------------
# An explicit target so CI can run the suite in the same image the binary is
# built from: `docker build --target test .`
FROM builder AS test
RUN CGO_ENABLED=0 go test ./test/unit/...

# ---- runtime --------------------------------------------------------------
FROM gcr.io/distroless/static-debian12:nonroot AS runtime

WORKDIR /app

# distroless/static has no shell and no package manager, so there is nothing
# for an attacker who achieves execution to pivot with. `nonroot` runs as
# uid 65532 rather than root.
COPY --from=builder /out/rate-limiter /app/rate-limiter
COPY --from=builder /out/demo-backend /app/demo-backend
COPY config.yaml /app/config.yaml

USER nonroot:nonroot
EXPOSE 8080

# The binary can check its own configuration, which gives the orchestrator a
# health signal that needs no shell or curl in the image.
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/app/rate-limiter", "-check-config"]

ENTRYPOINT ["/app/rate-limiter"]
