# syntax=docker/dockerfile:1.7

FROM --platform=$BUILDPLATFORM golang:1.27.2-bookworm AS build

ARG TARGETOS
ARG TARGETARCH

WORKDIR /src

# The root module replaces Jetstream with this local module.
COPY go.mod go.sum ./
COPY ./third_party/jetstream/go.mod third_party/jetstream/go.sum ./third_party/jetstream/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go mod download

COPY . .

ENV CGO_ENABLED=0
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -buildvcs=false -ldflags="-s -w -extldflags=-static" \
      -o /out/scratchpad ./demo/scratchpad && \
    GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -buildvcs=false -ldflags="-s -w -extldflags=-static" \
      -o /out/space-sync ./cmd/space-sync

# This distroless family includes HTTPS CA certificates, but no shell.
FROM gcr.io/distroless/static-debian12 AS runtime

COPY --from=build /out/scratchpad /usr/local/bin/scratchpad
COPY --from=build /out/space-sync /usr/local/bin/space-sync

# Root reads the unchanged, host-owned mode-0600 broker file and initializes
# fresh named volumes. Compose file secrets cannot remap bind-mounted ownership.
USER 0:0

EXPOSE 3000
ENTRYPOINT ["/usr/local/bin/scratchpad"]
