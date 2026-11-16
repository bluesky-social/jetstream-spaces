# Trail feed demo

A private, Strava-style activity feed on AT Protocol Spaces. Each account owns one protected space of GPS activities. The owner allows readers by handle or account ID, and the feed shows the signed-in viewer's own activities plus activities from every space that currently allows them.

Activities are uploaded as GPX, TCX, or FIT files. The app parses the file, derives distance, duration, elevation gain, start time, average speed, and pace, stores the original file as a protected blob, and draws the track on an OpenStreetMap map by default. Readers can cheer an activity; cheers are protected records in the cheerer's own space and are counted for everyone who can see the activity.

The app uses real OAuth and the draft Spaces APIs. A PDS is a user's Personal Data Server. Use an existing online PDS that supports these APIs. This guide does not create a PDS.

The separate space-sync daemon reads protected records and materializes them for the app. The daemon does not need an account password or its own account. The app uses the importable [`appclient` package](../../appclient) for catalogue pagination, authorization responses, and new-space hints.

After saving a new space in its catalogue, Trailfeed submits an availability hint to space-sync. Temporary submission failures trigger retries with increasing, randomized delays. Calls and waits share a three-second budget, and request cancellation stops retries.

Trailfeed releases its policy guard before submission. Signup and manual space creation can take up to three additional seconds before the browser receives the redirect. If delivery still fails, the app logs the failure and keeps signup successful.

Periodic catalogue reconciliation can discover the space later. Hint acceptance does not mean that synchronization finished. See the [app guide](../../docs/SPACE_SYNC_APP_GUIDE.md) for the retry rules.

Read [how space-sync fits into your app](../../docs/HOW_SPACE_SYNC_FITS.md) for the app and space-sync flow in words and sequence diagrams. It follows activities and cheers across spaces and explains how synchronization differs from viewer access.

## How the frontend is built

The browser UI is a [Lit](https://lit.dev/) application made of web components. The source lives in [`web/`](web). `npm run build` bundles the Lit components and Leaflet into [`static/app.js`](static/app.js) and [`static/app.css`](static/app.css). The Go app embeds those files with `//go:embed` together with the templates and Lexicons, so the deployed app is a **single Go binary**. The Dockerfile rebuilds the bundle in a Node stage and embeds that result in the Go build. The final application container is distroless and runs no Node process.

The Compose deployment also carries the `space-sync` daemon binary in the same image, because the two processes share a loopback network. The app itself has no external asset directory and no separate web server.

## Mapping

The map uses [Leaflet](https://leafletjs.com/) 1.9.4 with the standard OpenStreetMap raster tile service at `https://tile.openstreetmap.org/{z}/{x}/{y}.png`.

- No API key, account, or paid plan is required.
- The tile service is free to use at demo scale under the [OpenStreetMap Foundation tile usage policy](https://operations.osmfoundation.org/policies/tiles/). It requires visible attribution, which the map includes.
- The app does not prefetch tiles. Leaflet requests only the tiles needed for the current viewport.
- For production traffic, use your own tile server or a service such as [OpenFreeMap](https://openfreemap.org/) (vector tiles with MapLibre GL JS, no key) and update the CSP `img-src`/`connect-src` entries and the tile URL. Do not point a high-traffic deployment at the public OSM tile service.

Every activity card shows its map. The route is fetched from the app's own `/routes` endpoint when the card approaches the viewport, so a long feed does not download every route at once. The endpoint checks current membership before and after the download, and route geometry is cached in the app database after the first verified download.

## Requirements

Run all commands from the repository root. You need OpenSSL and accounts on an existing Spaces-capable PDS. For containers, install Docker with Docker Compose and create a Cloudflare Tunnel. For local Go processes, use an HTTPS reverse proxy and Go 1.27.3 or the repository's Nix development shell. To rebuild the frontend, use Node.js and npm.

Run one app process against each app database. The demo does not coordinate OAuth refresh or membership decisions across replicas. SQLite stores OAuth tokens, private keys, browser sessions, pending sign-in state, activity metadata, and parsed route geometry.

The reverse proxy examples use `trailfeed.example.com`. Replace it with your public app hostname.

## Public HTTPS and private services

Point the app hostname at your reverse proxy with a valid HTTPS certificate. Keep host access to the app on loopback. The examples use `127.0.0.1:3000`.

For Caddy:

```caddyfile
trailfeed.example.com {
    @daemon path /.well-known/did.json /xrpc/com.atproto.space.confirmRegistration /xrpc/com.atproto.space.notifySpaceUpdate
    handle @daemon {
        reverse_proxy 127.0.0.1:3004
    }
    handle {
        reverse_proxy 127.0.0.1:3000
    }
}
```

The public proxy must expose these routes without an extra proxy login challenge:

- `GET /oauth-client-metadata/public.json` publishes the active public client's metadata.
- `GET /oauth-client-metadata/confidential/<public-key>.json` publishes the active confidential client's metadata.
- `GET /oauth/callback` receives the OAuth login response.
- `GET /lexicons/<nsid>.json` serves the configured schema JSON. It does not register the schema.
- `GET /.well-known/did.json` serves the daemon's notification identity.
- `POST /xrpc/com.atproto.space.confirmRegistration` confirms registration by echoing the authority challenge.
- `POST /xrpc/com.atproto.space.notifySpaceUpdate` receives token-authenticated write, removal, deletion, and expiry hints.

Set `--public-origin` or `SPACE_SYNC_PUBLIC_ORIGIN` to the daemon's public HTTPS DNS origin. With `https://trailfeed.example.com`, the daemon registers that HTTPS endpoint and a per-space secret token with the authority. The DID document remains available for compatibility. Registration does not depend on it. See the [recommended deployment layout](../../README.md#suggested-deployment).

Do not expose the daemon's private listener on port 3002. It serves app control, the event stream, and archived records from all managed spaces.

Do not cache protected app responses at the proxy. Do not log OAuth callback query strings, tokens, broker secrets, or activity data. Keep the app's `Referrer-Policy: strict-origin` response header at the proxy.

## Shared broker secret

The broker secret authenticates requests between the app and daemon. Both processes read the same file at startup. Create it before you start either process:

```sh
umask 077
mkdir -p demo/trailfeed/.secrets
if [ ! -e demo/trailfeed/.secrets/trailfeed-broker-token ]; then
  (set -C; openssl rand -hex 32 > demo/trailfeed/.secrets/trailfeed-broker-token)
fi
```

Keep the existing secret if the file is present. The commands do not overwrite it or change its permissions. The repository ignores `.secrets/` and `data/`.

## Cheers

A cheer is a `rehab.syndrome.trailcheer` record in the cheerer's own protected space. It contains the activity's full space record address and a timestamp. The app writes one deterministic record key per cheerer and activity, so a retry cannot create a duplicate, and removing a cheer deletes that same record.

The app materializes cheer records from every managed space. The local `cheers` table is a materialized view, not an alternative source: every row comes from a `rehab.syndrome.trailcheer` record delivered by space-sync, and the rebuild path reconstructs it from the archive. The cheer handler never writes the table directly; it only calls `com.atproto.space.createRecord` and `com.atproto.space.deleteRecord`.

A cheer count is shown only on an activity the viewer can currently read, and the activity owner sees the same count. The cheerer's own activity list is unaffected: cheers are not activities. A viewer needs their own space before they can cheer, because the record must live somewhere the cheerer controls.

The app requests write access for both the activity and cheer collections in the viewer's own space. An older saved OAuth grant does not include the cheer collection; sign out and in after deploying this version.

## OAuth client modes

The demo supports public and confidential OAuth clients. Local Go processes default to confidential mode. Docker Compose defaults to public mode.

```sh
export TRAILFEED_OAUTH_CLIENT_MODE=public
```

Use a public app origin that is unique to trailfeed. OAuth client IDs and redirect URIs are derived from `TRAILFEED_PUBLIC_URL`. If another app uses the same origin, it can reuse the client metadata URL and callback, which lets authorization servers cache consent for the wrong app.

The matching flag is `--oauth-client-mode=public`. An explicit flag takes priority over the environment variable.

On the first confidential startup, the app creates a P-256 signing key in its private SQLite database and reuses it across restarts. Keep the app data directory or Compose app volume and protect its backups. An invalid saved key stops startup. The app does not silently replace it.

Space creation and membership use the current `com.atproto.space.createSpace` and `com.atproto.memberspace.*` endpoints. A space uses `com.atproto.memberspace.policy` with `publicRead`, `publicWrite`, `publishPolicy`, and `publishMembers` all false and no `allowedApps`, which makes the member list the only read and write authority.

The older `com.atproto.simplespace.*` endpoints are not implemented by the current Spaces alpha AppView; they return `501 MethodNotImplemented`. Do not use them for new spaces. The `space:` OAuth scopes cover the new calls, so no extra `rpc:` scope is requested.

An existing space is adopted only when its policy is the same private memberspace policy. A space with public access, an allowed-app list, published members, or another writer is rejected rather than silently shared.

Both modes request whole-space reads for allowed spaces, own record read/write/delete for activities and cheers, space management, and `blob` access for the three accepted activity MIME types. New consent is required when existing consent lacks those permissions, so sign out and in after upgrading a deployment that predates cheers. A client-mode change ends the app's saved grants but preserves synchronized activity metadata.

## Publish Lexicons before login

A Lexicon defines a record or space schema. An NSID names that schema. Publish all three Lexicons before you start OAuth login. Without publication, the PDS can reject login with `invalid_scope` and `Unable to retrieve space declarations`.

This deployment uses `rehab.syndrome.trailfeed` for spaces, `rehab.syndrome.trailactivity` for activities, and `rehab.syndrome.trailcheer` for cheers. Their namespace domain is `syndrome.rehab`. You need control of its DNS and an account that can publish repository records. The publisher can use a different PDS from the app's Spaces-capable PDS.

Use [publish-lexicons.sh](publish-lexicons.sh). It requires Bash, `jq`, and `goat`. It finds `goat` on `PATH` or at `~/go/bin/goat`. Set `GOAT` to another executable path if needed.

```sh
read -r -s -p 'Publisher app password: ' GOAT_PASSWORD
printf '\n'
GOAT_PASSWORD="$GOAT_PASSWORD" "$HOME/go/bin/goat" account login --username publisher.example
unset GOAT_PASSWORD
```

Preview the public records without login, network access, or publication:

```sh
demo/trailfeed/publish-lexicons.sh --dry-run
```

Publish all three schema records:

```sh
demo/trailfeed/publish-lexicons.sh
```

The script prints the logged-in publisher's DID and the required DNS TXT records. With the default names, add `_lexicon.syndrome.rehab` with value `did=<publisher-DID>`. The script does not change or check DNS.

The script publishes these public records:

| Schema | Collection | Record key (`rkey`) and JSON `id` |
| --- | --- | --- |
| Space | `com.atproto.lexicon.schema` | `rehab.syndrome.trailfeed` |
| Activity | `com.atproto.lexicon.schema` | `rehab.syndrome.trailactivity` |
| Cheer | `com.atproto.lexicon.schema` | `rehab.syndrome.trailcheer` |

The app serves the configured schemas at `/lexicons/<space-type>.json`, `/lexicons/<activity-collection>.json`, and `/lexicons/<cheer-collection>.json`. With the defaults these are `/lexicons/rehab.syndrome.trailfeed.json`, `/lexicons/rehab.syndrome.trailactivity.json`, and `/lexicons/rehab.syndrome.trailcheer.json`. Those routes do not publish the schemas.

## Run with Docker Compose

The [`compose.yaml`](compose.yaml) starts services named `app`, `space-sync`, and `cloudflared`. It builds both Go programs and the Lit bundle into the `space-sync-trailfeed:local` image. Its build context is the repository root. The tunnel uses `cloudflare/cloudflared:2026.11.0`.

Create a [remotely managed Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/get-started/create-remote-tunnel/). Add these published application routes in this order:

| Order | Hostname | Path | Service |
| --- | --- | --- | --- |
| 1 | `trailfeed.example.com` | `^/\.well-known/did\.json$` | `http://app:3004` |
| 2 | `trailfeed.example.com` | `^/xrpc/com\.atproto\.space\.(confirmRegistration\|notifySpaceUpdate)$` | `http://app:3004` |
| 3 | `trailfeed.example.com` | All paths | `http://app:3000` |

Export the daemon's public origin, the app URL, and the tunnel token before startup:

```sh
export TRAILFEED_PUBLIC_URL='https://trailfeed.example.com'
export SPACE_SYNC_PUBLIC_ORIGIN='https://trailfeed.example.com'
export CLOUDFLARE_TUNNEL_TOKEN='<your tunnel token>'
```

Compose rejects an unset or empty `TRAILFEED_PUBLIC_URL`, `SPACE_SYNC_PUBLIC_ORIGIN`, or `CLOUDFLARE_TUNNEL_TOKEN` before it starts any service. The app's public URL is bound into OAuth client metadata and the saved app configuration, so there is no safe fallback. Compose accepts these deployment settings:

| Environment variable | Compose default |
| --- | --- |
| `TRAILFEED_PDS_URL` | `https://spaces-alpha.host.bsky.network/` |
| `TRAILFEED_PUBLIC_URL` | Required |
| `TRAILFEED_OAUTH_CLIENT_MODE` | `public` |
| `TRAILFEED_SPACE_TYPE` | `rehab.syndrome.trailfeed` |
| `TRAILFEED_ACTIVITY_COLLECTION` | `rehab.syndrome.trailactivity` |
| `TRAILFEED_CHEER_COLLECTION` | `rehab.syndrome.trailcheer` |
| `TRAILFEED_HTTP_PORT` | `3000` |
| `TRAILFEED_NOTIFICATION_PORT` | `3004` |
| `SPACE_SYNC_PUBLIC_ORIGIN` | Required |
| `SPACE_SYNC_PUBLIC_JETSTREAM_URL` | `https://jetstream.us-east.bsky.network/` |

The PDS and public app URLs must be HTTPS roots without a port, credentials, a path, a query, or a fragment. Keep `TRAILFEED_PUBLIC_URL` set to the public HTTPS hostname, not the private proxy target.

The public app URL is saved in the app database on first startup. Changing `TRAILFEED_PUBLIC_URL` later makes the app refuse to start rather than mix OAuth client identities. To change it, use a fresh app data directory or Compose volume and sign in again, or keep the original URL. The daemon archive can stay in place; the app will rebuild its local view, but users must sign in again.

The app and daemon share the app container's network. The app uses `http://127.0.0.1:3002` for both archive access and the control WebSocket. Their paths and protocols remain separate on that one private listener. The daemon callback listener binds to `0.0.0.0:3004`. Compose publishes the app and callback ports only on host loopback for a local proxy. Cloudflare reaches them at `http://app:3000` and `http://app:3004`.

The projection consumer uses the Spaces endpoint family, including `/xrpc/network.bsky.jetstream.spaces.subscribeEvents`. Go consumers select it with `jetstream.WithSpaces()` and TypeScript consumers with `mode: "spaces"`. The namespace selects the Spaces API contract. There is no `getCapabilities` endpoint or public fallback. The [app guide](../../docs/SPACE_SYNC_APP_GUIDE.md#7-consume-the-private-archive-into-a-projection) lists all seven endpoints. The public account stream and authority callbacks keep their existing routes.

Start all three containers from the repository root:

```sh
docker compose -f demo/trailfeed/compose.yaml up --build -d
docker compose -f demo/trailfeed/compose.yaml logs -f app space-sync cloudflared
```

Compose creates two persistent named volumes: `trailfeed-data` at `/data/trailfeed` and `space-sync-data` at `/data/archive`. Keep the app volume and its matching archive volume together. Keep the same Compose project name across restarts. Do not run `docker compose ... down -v` if you need the data.

Stop all containers without deleting data:

```sh
docker compose -f demo/trailfeed/compose.yaml stop
```

## Run with local Go processes

Create the broker secret as described above. Set the app configuration:

```sh
umask 077
mkdir -p data/trailfeed data/trailfeed-space-sync
export TRAILFEED_PDS_URL='https://spaces-alpha.host.bsky.network/'
export TRAILFEED_PUBLIC_URL='https://trailfeed.example.com'
export TRAILFEED_BROKER_TOKEN_FILE="$PWD/demo/trailfeed/.secrets/trailfeed-broker-token"
export TRAILFEED_SPACE_TYPE='rehab.syndrome.trailfeed'
export TRAILFEED_ACTIVITY_COLLECTION='rehab.syndrome.trailactivity'
export TRAILFEED_CHEER_COLLECTION='rehab.syndrome.trailcheer'
export SPACE_SYNC_PUBLIC_ORIGIN="$TRAILFEED_PUBLIC_URL"
```

Start the app:

```sh
go run ./demo/trailfeed
```

In another terminal at the repository root, start the daemon:

```sh
go run ./cmd/space-sync \
  --notification-listen 127.0.0.1:3004 \
  --public-origin "$SPACE_SYNC_PUBLIC_ORIGIN" \
  --listen 127.0.0.1:3002 \
  --broker-token-file "$PWD/demo/trailfeed/.secrets/trailfeed-broker-token" \
  --public-jetstream-url https://jetstream.us-east.bsky.network/ \
  --data-dir ./data/trailfeed-space-sync
```

Keep the default historical backfill enabled. Do not add `--relay-only` if you need existing activities. Keep the app database and its matching daemon archive together across restarts.

Open the public HTTPS app URL and sign in. Login creates or adopts the account's private space. If setup fails, the page keeps a setup button. The app refuses an existing space that permits another writer.

## Use the page

1. Sign in. The app sets up your account.
2. Open **Add activity** and upload a GPX, TCX, or FIT file with a title and activity type. The server parses the file and stores distance, duration, elevation gain, and start time. The card derives average speed and pace from those stored values for display.
3. Open **Who can see** and allow people by handle or account ID. They can see every activity in your account; they cannot add activities.
4. The feed shows your activities and activities from everyone whose current access list includes you. Each person's current list is checked when the page is served.
5. Each card shows its map automatically. When the card approaches the viewport, the browser fetches the verified route from `/routes` and draws it with Leaflet.
6. Other people can press **Cheer** on your activities. The cheer is written as a record in their own space, and the count is visible to everyone who can see the activity.
7. Use **Delete** on your own activity to remove the record through your PDS.

The feed updates after space-sync delivers new records. Reload the page to see new activities. A `notice=uploaded` message means the blob and record were confirmed; the local view appears after stream delivery.

## Supported files and the record

| Format | Detection | MIME type |
| --- | --- | --- |
| GPX | XML root `gpx` | `application/gpx+xml` |
| TCX | XML root `TrainingCenterDatabase` | `application/vnd.garmin.tcx+xml` |
| FIT | `.FIT` signature at bytes 8–11 | `application/vnd.ant.fit` |

The parser trusts the content, not the file name. It accepts UTF-8, US-ASCII, and ISO-8859-1 XML. It reads GPX track segments and routes, TCX laps and trackpoints, and FIT record messages, including compressed timestamps. Indoor TCX/FIT files with totals but no GPS points are accepted; the card shows their statistics and a no-GPS message.

Limits:

- 2 MiB per file.
- 500,000 parsed track points.
- 1,200 points sent to the browser per map (the full track is summarized on the server).
- 120-character title, 500-character description.
- Route geometry is cached after the first verified download and capped at 4,000 cached routes.

The activity record contains a `route` blob reference plus `routeFormat`, `title`, `sport`, `description`, `startedAt`, `durationSeconds`, `distanceMeters`, and `elevationGainMeters`. Distance and elevation are integer meters, matching the AT Protocol data model, which does not carry non-integer numbers.

## Sync and storage

SQLite stores OAuth state, managed spaces, activity metadata, reader denials, account visibility, stream progress, and parsed route geometry. It does not store original route bytes. The daemon archives the blob-bearing record, not the blob content. space-sync is not a backup of blob or route bytes.

The app validates every incoming record's CID and fields before projecting it. It stores only records written by the space owner. Account deactivation hides the author's activities until recovery succeeds, while account deletion and space removal remove the affected records from the app's view. A deleted space is not recreated automatically.

Deleting an activity removes its record. The app also removes its parsed route geometry from the local cache once no remaining activity references that blob. The PDS may retain the original blob until its own garbage collection.

Route downloads use the space owner's OAuth grant to obtain a delegation token, exchange a fresh P-256 credential with the space host, and read the blob. The app verifies the blob CID, size, and format before rendering. It rechecks the signed-in viewer's current membership before and after the network download. There is no global blob-by-CID endpoint.

The app enforces owner-only writes and current reader checks in the web process. Backend synchronization permission does not authorize a browser.

## Security limits

This demo provides access control, not end-to-end encryption. The PDS, space authority, app host, and daemon host can read activity data. HTTPS protects traffic, not data already stored on those hosts. The app does not encrypt its SQLite database or archive files. Protect disks and backups separately.

Do not expose the archive, app WebSocket, or notification listener beyond the documented routes. Do not put secrets in environment variables that are visible to browsers.

## Code and checks

- [`route_parse.go`](route_parse.go) parses GPX, TCX, and FIT and derives summaries.
- [`activities.go`](activities.go) uploads blobs, creates records, fetches protected route blobs, and serves the authorized `/routes` endpoint.
- [`projection.go`](projection.go) builds the SQLite view from space-sync events.
- [`web.go`](web.go) serves the shell, allowlist, upload forms, and bootstrap data.
- [`web/src`](web/src) contains the Lit web components and the Leaflet map component.
- [`sync.go`](sync.go) supplies the [`appclient`](../../appclient) adapters.

Rebuild the frontend after changing `web/src`:

```sh
cd demo/trailfeed/web
npm ci
npm run build
```

Then build the single binary:

```sh
go build -o trailfeed ./demo/trailfeed
```

Run the tests:

```sh
go test -race ./demo/trailfeed
```

The tests cover all three file parsers, FIT CRC and compressed timestamps, activity and cheer projection and rejection rules, cheer record creation and removal, rebuild publication, blob verification, record creation, current and paginated membership checks, and local denial fencing.
