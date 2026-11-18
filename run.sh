export TRAILFEED_PDS_URL='https://spaces-alpha.host.bsky.network/'
export TRAILFEED_PUBLIC_URL='https://syndrome.rehab'
export TRAILFEED_BROKER_TOKEN_FILE="$PWD/demo/trailfeed/.secrets/trailfeed-broker-token"
# The archive and app control connection share one private daemon root.
export TRAILFEED_JETSTREAM_SPACES_URL='http://127.0.0.1:3002'
# Set JETSTREAM_SPACES_PUBLIC_ORIGIN in .jetstream-spaces.env for jetstream-spaces.sh.
# Proxy both notification callback routes to the daemon's public listener.
export TRAILFEED_SPACE_TYPE='rehab.syndrome.trailfeed'
export TRAILFEED_ACTIVITY_COLLECTION='rehab.syndrome.trailactivity'
export TRAILFEED_CHEER_COLLECTION='rehab.syndrome.trailcheer'
go run ./demo/trailfeed
