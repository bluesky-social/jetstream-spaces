#!/bin/bash
#

source "$(dirname -- "${BASH_SOURCE[0]}")/.spacesync.env"
export SPACE_SYNC_PUBLIC_JETSTREAM_URL=https://jetstream.us-east.bsky.network/
# Set SPACE_SYNC_BROKER_TOKEN_FILE in .spacesync.env to demo/trailfeed/.secrets/trailfeed-broker-token.
# Set SPACE_SYNC_PUBLIC_ORIGIN in .spacesync.env to the daemon's public HTTPS origin.
# Proxy /.well-known/did.json and both signed callbacks to the notification listener.
# The app opens its WebSocket at http://127.0.0.1:3003/app.
: "${SPACE_SYNC_BROKER_TOKEN_FILE:?Set the shared secret file in .spacesync.env}"
: "${SPACE_SYNC_PUBLIC_ORIGIN:?Set the public HTTPS origin in .spacesync.env}"

go run ./cmd/space-sync \
  --app-listen 127.0.0.1:3003 \
  --notification-listen :3004 \
  --public-origin "$SPACE_SYNC_PUBLIC_ORIGIN" \
  --listen 127.0.0.1:3002 \
  --data-dir ./data/space-sync-round-test \
  --reconcile-interval 5s
