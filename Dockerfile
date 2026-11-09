# syntax=docker/dockerfile:1.7

FROM --platform=$BUILDPLATFORM golang:1.27.2-bookworm AS build

ARG TARGETOS
ARG TARGETARCH

WORKDIR /src

# The root module replaces Jetstream with the local module.
COPY go.mod go.sum ./
COPY third_party/jetstream/go.mod third_party/jetstream/go.sum ./third_party/jetstream/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go mod download

COPY . .

ENV CGO_ENABLED=0
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -buildvcs=false -ldflags="-s -w" \
      -o /out/space-sync ./cmd/space-sync && \
    mkdir /out/data

FROM gcr.io/distroless/static-debian12:nonroot AS runtime

ARG VERSION=dev
ARG COMMIT=unknown
ARG DATE=unknown

LABEL org.opencontainers.image.title="space-sync" \
      org.opencontainers.image.description="Archive and live stream for AT Protocol Spaces" \
      org.opencontainers.image.source="https://github.com/bluesky-social/space-sync" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${DATE}"

COPY --from=build /out/space-sync /usr/local/bin/space-sync
COPY --from=build --chown=65532:65532 /out/data /data

ENV SPACE_SYNC_DATA_DIR=/data
WORKDIR /data
USER 65532:65532

EXPOSE 3002 3004
ENTRYPOINT ["/usr/local/bin/space-sync"]
