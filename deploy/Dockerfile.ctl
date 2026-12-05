# Multi-stage hardened image for assistantctl (memory, dreaming, and config validation CLI).
# Build context must be the framework/ directory:
#   podman build -f deploy/Dockerfile.ctl -t open-personal-ai/assistantctl:local .

FROM docker.io/library/golang:1.24-alpine AS builder

ARG TARGETOS=linux
ARG TARGETARCH

WORKDIR /src
COPY go.mod go.sum ./
COPY adapters ./adapters
COPY cmd ./cmd
COPY internal ./internal
COPY pkg ./pkg
COPY spec ./spec

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/assistantctl ./cmd/assistantctl

FROM gcr.io/distroless/static-debian12:nonroot

USER 65532:65532
WORKDIR /

COPY --from=builder /out/assistantctl /usr/local/bin/assistantctl
COPY --from=builder /src/spec /usr/share/framework/spec

ENTRYPOINT ["/usr/local/bin/assistantctl"]
