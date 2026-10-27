export DEMO_PDS_URL='https://spaces-alpha.host.bsky.network/'
export DEMO_PUBLIC_URL='https://syndrome.rehab'
export DEMO_BROKER_TOKEN_FILE="$PWD/demo/privatefeed/.secrets/demo-broker-token"
export DEMO_SPACE_TYPE='industries.geesawra.privatefeed'
export DEMO_POST_COLLECTION='industries.geesawra.privatepost'
go run ./demo/privatefeed
