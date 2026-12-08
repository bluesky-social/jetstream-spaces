# syntax=docker/dockerfile:1.29

FROM --platform=$BUILDPLATFORM golang:1.27.5-bookworm AS build

ARG TARGETOS
ARG TARGETARCH

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go mod download

COPY . .

ENV CGO_ENABLED=0
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -buildvcs=false -ldflags="-s -w" \
      -o /out/jetstream-spaces ./cmd/jetstream-spaces && \
    mkdir /out/data

FROM gcr.io/distroless/static-debian12:nonroot AS runtime

ARG VERSION=dev
ARG COMMIT=unknown
ARG DATE=unknown

LABEL org.opencontainers.image.title="jetstream-spaces" \
      org.opencontainers.image.description="Archive and live stream for AT Protocol Spaces" \
      org.opencontainers.image.source="https://github.com/bluesky-social/jetstream-spaces" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${DATE}"

COPY --from=build /out/jetstream-spaces /usr/local/bin/jetstream-spaces
COPY --from=build --chown=65532:65532 /out/data /data

ENV JETSTREAM_SPACES_DATA_DIR=/data
WORKDIR /data
USER 65532:65532

EXPOSE 3002 3004
ENTRYPOINT ["/usr/local/bin/jetstream-spaces"]
