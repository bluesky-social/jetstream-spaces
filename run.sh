export DEMO_PDS_URL='https://spaces-alpha.host.bsky.network/'
export DEMO_PUBLIC_URL='https://syndrome.rehab'
export DEMO_BROKER_TOKEN_FILE="$PWD/demo/privatefeed/.secrets/demo-broker-token"
# The archive and app connection use separate daemon listeners.
export DEMO_SPACE_SYNC_URL='http://127.0.0.1:3002'
export DEMO_SPACE_SYNC_APP_URL='http://127.0.0.1:3003'
# Set SPACE_SYNC_PUBLIC_ORIGIN in .spacesync.env for spacesync.sh.
# Proxy the daemon's DID document and both signed callbacks to its public listener.
export DEMO_SPACE_TYPE='industries.geesawra.privatefeed'
export DEMO_POST_COLLECTION='industries.geesawra.privatepost'
go run ./demo/privatefeed
