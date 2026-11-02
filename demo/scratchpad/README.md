# Private scratchpad

This app has one private note per account. It uses plain HTML forms, with no JavaScript or sharing controls. The note text lives in a protected `text/plain` blob on the user's PDS. A PDS is a user's Personal Data Server.

space-sync supplies the app's record view. The app never reads note records directly from the PDS. It downloads the current blob with a credential obtained through the signed-in user's OAuth session.

Read [how space-sync fits into your app](../../docs/HOW_SPACE_SYNC_FITS.md) for a multi-user example built around trailfeed. It explains the app and daemon boundaries in words and sequence diagrams.

## Requirements

Run the commands below from the repository root. Use Docker Compose, Go 1.27.2, or the repository's Nix shell. You need an existing Spaces-capable PDS, a public HTTPS app hostname, and a reverse proxy. Use the app and daemon from the same checkout because the scratchpad requires the stream progress and initial import APIs.

The PDS and authority must support the pinned Indigo branch's credential format and STAR snapshots. They must support response MACs, which check data with a shared secret. Writers need a dedicated P-256 `#atproto_kem` key. Older CAR-based Spaces services are not supported.

Run one app process per database. The app does not coordinate OAuth refresh or policy guards across replicas. Keep its data directory and matching daemon archive across restarts. This demo has its own [`compose.yaml`](compose.yaml) and [`Dockerfile`](Dockerfile), separate from the [private feed demo](../privatefeed/README.md).

## Publish the schemas

Use two schema identifiers in a namespace that you control. Replace the example identifiers below before publication. Sign in to the schema publisher account with `goat account login`. Install `jq` and `goat` before using the publication script.

```sh
export SCRATCHPAD_SPACE_TYPE='com.example.scratchpadspace'
export SCRATCHPAD_COLLECTION='com.example.scratchpadnote'

bash demo/scratchpad/publish-lexicons.sh --dry-run
bash demo/scratchpad/publish-lexicons.sh
```

The script prints the required `_lexicon` DNS TXT records. Configure those records before OAuth login. The public `/lexicons/space.json` and `/lexicons/note.json` routes show the configured schemas, but those routes do not publish them.

The note schema uses the fixed record key `self`. Its `body` field is a blob reference with MIME type `text/plain` and a maximum size of 65,536 bytes. Its `updatedAt` field records the save time. There is no inline text field.

## Set up HTTPS and the broker secret

The proxy rules below use the native Go process ports. Compose uses UI port 3000 and notification port 3004 instead. Do not reuse the native upstream ports for Compose.

Point the public HTTPS app hostname at `http://127.0.0.1:3003`. Send the DID document and both signed notification paths to the daemon public listener on port 3006. Keep the archive on port 3004 and app WebSocket listener on port 3005 private. Authorities must reach the document and callbacks without an interactive login challenge.

For an Nginx proxy, place these rules before the general app route:

```nginx
location = /.well-known/did.json {
    proxy_pass http://127.0.0.1:3006;
}
location = /xrpc/com.atproto.space.notifyWrite {
    proxy_pass http://127.0.0.1:3006;
}
location = /xrpc/com.atproto.space.notifySpaceDeleted {
    proxy_pass http://127.0.0.1:3006;
}
location / {
    proxy_pass http://127.0.0.1:3003;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto https;
}
```

Set `--public-origin https://scratchpad.example.com` or `SPACE_SYNC_PUBLIC_ORIGIN` to share the app's public origin. The daemon derives `did:web:scratchpad.example.com#space-sync` and automatically serves its DID document at `/.well-known/did.json`. No static document setup is needed.

For a separate daemon origin, use `--public-origin https://sync.scratchpad.example.com` and proxy that hostname's root to port 3006. Keep `SCRATCHPAD_PUBLIC_URL` set to the app's origin. Route all app UI paths to port 3003, not the daemon. The public origin must use HTTPS and a DNS hostname without credentials, paths, queries, or fragments. The current DID resolver does not support nondefault ports.

The app does not publish a notification DID document or relay signed callbacks. It opens an authenticated WebSocket to the daemon for catalogue requests, authorization responses, and new-space hints. Private app and archive URLs can use plaintext HTTP roots on localhost or private IP addresses.

Create a separate broker secret for this installation. The command preserves an existing file. Both app and daemon read the same file at startup.

```sh
mkdir -p demo/scratchpad/.secrets
(umask 077; test -e demo/scratchpad/.secrets/scratchpad-broker-token || openssl rand -hex 32 > demo/scratchpad/.secrets/scratchpad-broker-token)
export SCRATCHPAD_BROKER_TOKEN_FILE="$PWD/demo/scratchpad/.secrets/scratchpad-broker-token"
```

Do not commit the secret or expose it to browsers. If you change it, restart both processes. Saved OAuth sessions and app signing keys also require private storage.

## Run with Docker Compose

Create the broker secret and publish the schemas as described above. Set the PDS URL, app origin, and schema identifiers explicitly. Set `SPACE_SYNC_PUBLIC_ORIGIN` to the daemon's public origin, even when both processes share a domain.

Compose also starts a Cloudflare Tunnel client and requires a privately supplied `CLOUDFLARE_TUNNEL_TOKEN`. Configure its DID document and both notification routes to reach `http://app:3004`. Route the remaining app traffic to `http://app:3000`. The repository does not include the tunnel's public routing configuration.

```sh
export SCRATCHPAD_PDS_URL='https://your-spaces-pds.example'
export SCRATCHPAD_PUBLIC_URL='https://scratchpad.example.com'
export SPACE_SYNC_PUBLIC_ORIGIN="$SCRATCHPAD_PUBLIC_URL"

docker compose -f demo/scratchpad/compose.yaml up -d --build
```

The deployment uses host ports 3000 and 3004, matching privatefeed. Stop the previous demo before starting this one on the same domain and ports. Keep its volumes so that you can switch back. Scratchpad uses its own image, broker secret, and named data volumes. Ports 3002 and 3003 stay private inside the app container's network.

Compose reads `demo/scratchpad/.secrets/scratchpad-broker-token` and mounts it read-only at `/run/secrets/scratchpad-broker-token` in both processes. It uses confidential OAuth by default and keeps `SPACE_SYNC_PUBLIC_ORIGIN` explicitly required.

## Run without Docker

Replace the two HTTPS URLs below with your PDS and public app URL. Keep the schema variables from the publication step in this shell. The PDS URL must match the PDS that actually hosts the signed-in account.

```sh
export SCRATCHPAD_PDS_URL='https://your-spaces-pds.example'
export SCRATCHPAD_PUBLIC_URL='https://scratchpad.example.com'
export SCRATCHPAD_DATA_DIR='./data/scratchpad'
export SCRATCHPAD_SPACE_SYNC_URL='http://127.0.0.1:3004'
export SCRATCHPAD_SPACE_SYNC_APP_URL='http://127.0.0.1:3005'

go run ./demo/scratchpad
```

In another shell, start the matching daemon:

```sh
go run ./cmd/space-sync \
  --app-listen 127.0.0.1:3005 \
  --notification-listen 127.0.0.1:3006 \
  --public-origin https://scratchpad.example.com \
  --listen 127.0.0.1:3004 \
  --data-dir ./data/scratchpad-space-sync \
  --broker-token-file "$PWD/demo/scratchpad/.secrets/scratchpad-broker-token" \
  --public-jetstream-url https://jetstream.us-east.bsky.network/
```

Do not pass `--relay-only`. That mode does not import all current records and cannot provide the initial import proof that unlocks the scratchpad. The public account stream supplies account status changes, not the private note or blob.

Open the public HTTPS app URL and sign in. Login creates or adopts the account's private space. If setup fails, the page retains a setup button. The app refuses an existing space that permits another reader or writer.

The app defaults to a confidential OAuth client with a saved signing key. Set `SCRATCHPAD_OAUTH_CLIENT_MODE=public` for a public client. Both modes request whole-space reads, own record writes and deletion, space management, and `blob:text/plain`. New consent is required when existing consent lacks those permissions. A client-mode change ends the app's saved grants but preserves synchronized note metadata.

## Use the page

The editor stays locked while the app imports an existing note or recovers history. Reload the page to check progress. A missing local row never becomes an empty editor before the initial import is confirmed.

Save uploads a UTF-8 blob and updates the fixed note record. The local record view changes only when space-sync delivers the record event. The page waits for that event before allowing another edit. Save preserves empty text as an empty blob. It does not mean Clear.

Clear deletes the note record through the user's PDS. The page waits for the streamed deletion before showing an empty scratchpad. This removes the record reference, not every retained copy of old blob bytes.

When a ready page has a note, the app obtains a fresh viewer credential and downloads the referenced blob. It checks the size, content digest, and UTF-8 encoding before rendering escaped text. It then checks the current grant, record reference, and account visibility again. It does not cache blob bytes or offer a global blob-by-CID endpoint.

The app rejects forms whose synchronized record version is stale. The draft write API does not provide compare-and-swap protection against other clients. Changes made outside this app still follow the PDS's write behavior.

## Sync and storage

SQLite stores OAuth state, managed spaces, blob reference metadata, account visibility, and stream progress. It does not store note text. The daemon archives the small blob-bearing record, not the blob bytes. space-sync is not a backup of blob content.

The app binds its checkpoint to the daemon's durable `archiveId`. Each source supplies an `initialImportToken` and an inclusive `initialImportThrough` cursor after a durable import. The consumer requests ordered progress and commits coverage only after the preceding records. It also waits for a live `CaughtUp` statement, not just a connected socket.

A new catalogue entry triggers archive replay because the shared consumer can pass a space's old records before its owner signs in. Account reactivation also triggers replay to recover retained records that were hidden while the account was inactive. Recovery temporarily locks every editor, not just the affected account. This keeps the demo's publication rules small. A deleted space is not recreated automatically.

The app enforces owner-only access on every serving and mutation path. Backend synchronization permission does not authorize a browser. These are access controls, not end-to-end encryption. The PDS, authority, and app host can read the text.

## Code and checks

[`sync.go`](sync.go) supplies the [`appclient`](../../appclient) adapters. [`projection.go`](projection.go) builds the SQLite view, and [`readiness.go`](readiness.go) joins source import proofs with committed consumer progress. [`blob.go`](blob.go) performs viewer credential exchange and blob I/O. [`web.go`](web.go) serves the HTML forms.

[`protocol`](../../protocol) supplies the shared Go wire types, errors, and constants. The [public WebSocket contract](../../docs/APP_WEBSOCKET_PROTOCOL.md) is independent of the Go client package.

Run `go run ./demo/scratchpad --help` for flags and environment variables. Run the app tests from the repository root:

```sh
go test -race ./demo/scratchpad
```

The tests use controlled OAuth state, protected PDS requests, and the real archive and stream client. They cover initial empty state, hidden-record recovery after restart, stale responses, account isolation, and writes that cannot change the view without stream delivery. See the [app development guide](../../docs/SPACE_SYNC_APP_GUIDE.md) for the full integration contract.
