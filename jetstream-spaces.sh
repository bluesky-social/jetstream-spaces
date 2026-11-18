#!/bin/bash
#

source "$(dirname -- "${BASH_SOURCE[0]}")/.jetstream-spaces.env"
export JETSTREAM_SPACES_PUBLIC_JETSTREAM_URL=https://jetstream.us-east.bsky.network/
# Set JETSTREAM_SPACES_BROKER_TOKEN_FILE in .jetstream-spaces.env to demo/trailfeed/.secrets/trailfeed-broker-token.
# Set JETSTREAM_SPACES_PUBLIC_ORIGIN in .jetstream-spaces.env to the daemon's public HTTPS origin.
# Proxy both notification callback routes to the notification listener.
# The app opens control and event connections through http://127.0.0.1:3002.
: "${JETSTREAM_SPACES_BROKER_TOKEN_FILE:?Set the shared secret file in .jetstream-spaces.env}"
: "${JETSTREAM_SPACES_PUBLIC_ORIGIN:?Set the public HTTPS origin in .jetstream-spaces.env}"

go run ./cmd/jetstream-spaces \
  --notification-listen :3004 \
  --public-origin "$JETSTREAM_SPACES_PUBLIC_ORIGIN" \
  --listen 127.0.0.1:3002 \
  --data-dir ./data/jetstream-spaces-round-test \
  --reconcile-interval 5s
