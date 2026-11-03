export TRAILFEED_PDS_URL='https://spaces-alpha.host.bsky.network/'
export TRAILFEED_PUBLIC_URL='https://syndrome.rehab'
export TRAILFEED_BROKER_TOKEN_FILE="$PWD/demo/trailfeed/.secrets/trailfeed-broker-token"
# The archive and app control connection use separate private daemon listeners.
export TRAILFEED_SPACE_SYNC_URL='http://127.0.0.1:3002'
# Set SPACE_SYNC_PUBLIC_ORIGIN in .spacesync.env for spacesync.sh.
# Proxy the daemon's DID document and both signed callbacks to its public listener.
export TRAILFEED_SPACE_TYPE='rehab.syndrome.trailfeed'
export TRAILFEED_ACTIVITY_COLLECTION='rehab.syndrome.trailactivity'
export TRAILFEED_CHEER_COLLECTION='rehab.syndrome.trailcheer'
go run ./demo/trailfeed
