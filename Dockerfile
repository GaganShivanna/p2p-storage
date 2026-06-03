# Multi-stage build producing one minimal image that contains all three
# service binaries (metadata, peer, gateway). Each Kubernetes workload selects
# the binary it needs via `command:`. Binaries are static (CGO disabled) so they
# run on the tiny distroless static base with no libc.

FROM golang:1.25-bookworm AS build
WORKDIR /src

# Cache module downloads independently of source changes.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# Build all three static binaries. -trimpath/-ldflags keep the images lean.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/metadata ./cmd/metadata && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/peer ./cmd/peer && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

FROM gcr.io/distroless/static:nonroot
COPY --from=build /out/metadata /out/peer /out/gateway /usr/local/bin/
USER nonroot:nonroot
# No ENTRYPOINT: the k8s manifests set `command` per service.
