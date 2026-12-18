# syntax=docker/dockerfile:1.29

FROM --platform=$BUILDPLATFORM node:26.15.1-bookworm AS web

WORKDIR /src

COPY demo/trailfeed/web/package.json demo/trailfeed/web/package-lock.json ./demo/trailfeed/web/
RUN cd demo/trailfeed/web && npm ci --no-audit --no-fund

COPY demo/trailfeed/web ./demo/trailfeed/web
COPY demo/trailfeed/static ./demo/trailfeed/static
RUN cd demo/trailfeed/web && npm run build

FROM --platform=$BUILDPLATFORM golang:1.27.4-bookworm AS build

ARG TARGETOS
ARG TARGETARCH

WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go mod download

COPY . .
# The Node stage owns the frontend bundle. Copy it over the checked-in build so
# the binary always embeds the Lit components from this source tree.
COPY --from=web /src/demo/trailfeed/static/ /src/demo/trailfeed/static/

ENV CGO_ENABLED=0
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -buildvcs=false -ldflags="-s -w -extldflags=-static" \
      -o /out/trailfeed ./demo/trailfeed && \
    GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -buildvcs=false -ldflags="-s -w -extldflags=-static" \
      -o /out/jetstream-spaces ./cmd/jetstream-spaces

# This distroless family includes HTTPS CA certificates, but no shell.
FROM gcr.io/distroless/static-debian12 AS runtime

COPY --from=build /out/trailfeed /usr/local/bin/trailfeed
COPY --from=build /out/jetstream-spaces /usr/local/bin/jetstream-spaces

# Root reads the unchanged, host-owned mode-0600 broker file and initializes
# fresh named volumes. Compose file secrets cannot remap bind-mounted ownership.
USER 0:0

EXPOSE 3000
ENTRYPOINT ["/usr/local/bin/trailfeed"]
