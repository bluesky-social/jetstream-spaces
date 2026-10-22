#!/bin/bash
#

source "$(dirname -- "${BASH_SOURCE[0]}")/.spacesync.env"
export SPACE_SYNC_PUBLIC_JETSTREAM_URL=https://jetstream.us-east.bsky.network/
# Set SPACE_SYNC_BROKER_TOKEN_FILE in .spacesync.env to the shared broker secret file.
# The host app serves both listManagedSpaces and getAuthorization at --app-url.

go run ./cmd/space-sync \
  --app-url http://127.0.0.1:3030 \
  --listen 127.0.0.1:3002 \
  --data-dir ./data/space-sync-round-test \
  --reconcile-interval 5s
