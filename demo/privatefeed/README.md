# Private feed demo

This Go app provides text posts with author-approved readers. It uses real OAuth and the draft AT Protocol Spaces APIs. A PDS is a user's Personal Data Server. Use an existing online PDS that supports these APIs. This guide does not create a PDS.

The app stores a local view of posts. The separate space-sync daemon reads protected records and sends updates to the app. The daemon does not need an account password or its own account.

The demo uses the importable [`appclient` package](../../appclient) for catalogue pagination, authorization responses, and new-space hints over an authenticated WebSocket. The [adapters](sync.go) keep owner selection and grant checks in the demo. OAuth, the post database, feed recovery, and viewer access remain app code. See the [Go integration guide](../../docs/SPACE_SYNC_APP_GUIDE.md#go-integration-with-appclient) to use the package in another app.

The shared Go wire types, errors, and constants live in [`protocol`](../../protocol). The [public WebSocket contract](../../docs/APP_WEBSOCKET_PROTOCOL.md) also supports clients written in other languages.

## Requirements

Run all commands from the repository root. You need OpenSSL and accounts on an existing Spaces-capable PDS. For containers, install Docker with Docker Compose and create a Cloudflare Tunnel. For local Go processes, use an HTTPS reverse proxy and Go 1.27.2 or the repository's Nix development shell.

Run one app process against each app database. The demo does not coordinate OAuth refresh or membership decisions across replicas. SQLite stores OAuth tokens, private keys, browser sessions, and pending sign-in state.

The reverse proxy examples use `feed.example.com`. Replace it with your public app hostname. The Compose defaults below use `syndrome.rehab`.

The public account stream does not carry private posts. The daemon reads private posts through permissions supplied by the app. See the [app development guide](../../docs/SPACE_SYNC_APP_GUIDE.md) for protocol details.

## Public HTTPS and private services

Point the app hostname at your reverse proxy. Use a valid HTTPS certificate. Keep host access to the app on loopback. The examples use `127.0.0.1:3000`.

Expose the app through HTTPS, but block its private integration routes. For Caddy, use this site block:

```caddyfile
feed.example.com {
    @daemon path /.well-known/did.json /xrpc/com.atproto.space.notifyWrite /xrpc/com.atproto.space.notifySpaceDeleted
    handle @daemon {
        reverse_proxy 127.0.0.1:3004
    }
    handle {
        reverse_proxy 127.0.0.1:3000
    }

}
```

Do not publish port 3002 or proxy it to the internet. Its archive includes posts from all managed spaces. Separate containers do not share loopback by default. The Compose setup below explicitly shares loopback between its containers. The local Go instructions run both processes on the same host.

The public proxy must expose these routes without an extra proxy login challenge:

- `GET /oauth-client-metadata/public.json` publishes the active public client's metadata.
- `GET /oauth-client-metadata/confidential/<public-key>.json` publishes the active confidential client's metadata.
- `GET /oauth/callback` receives the OAuth login response.
- `GET /lexicons/<nsid>.json` serves the configured schema JSON. It does not register the schema.
- `GET /.well-known/did.json` serves the daemon's notification identity.
- `POST /xrpc/com.atproto.space.notifyWrite` receives signed write notifications.
- `POST /xrpc/com.atproto.space.notifySpaceDeleted` receives signed deletion notifications.

For `https://feed.example.com`, public mode uses the client ID `https://feed.example.com/oauth-client-metadata/public.json`. Confidential mode uses `https://feed.example.com/oauth-client-metadata/confidential/<public-key>.json`. The last path segment contains the public signing key, never the private key. Both modes use the callback URL `https://feed.example.com/oauth/callback`. These addresses come from `--public-url`, not the private app address.

Set `--public-origin` or `SPACE_SYNC_PUBLIC_ORIGIN` to the public HTTPS origin where the daemon runs. With `https://feed.example.com`, the daemon derives `did:web:feed.example.com#space-sync`. It automatically serves the DID document at `/.well-known/did.json` and advertises the same origin as its service endpoint. No static DID document setup is needed.

The proxy above shares the app origin. For a separate daemon origin, set `SPACE_SYNC_PUBLIC_ORIGIN=https://notifications.example.com`. Proxy that hostname's root to port 3004 and keep `DEMO_PUBLIC_URL` set to the app's origin. App UI paths still go to port 3000. The daemon authenticates authority signatures, and the app does not relay notifications.

Use an HTTPS DNS origin without credentials, a path, a query, or a fragment. The current DID resolver does not support nondefault ports. Keep app and archive listeners private in either deployment.

The app opens an authenticated WebSocket to the daemon app listener on port 3003. Catalogue requests, authorization responses, and new-space hints use that connection. Keep both port 3003 and the archive on port 3002 private. Localhost and private IP addresses can use plaintext HTTP roots. Public callback traffic still needs HTTPS.

Do not cache protected app responses at the proxy. Do not log OAuth callback query strings, tokens, broker secrets, or private post bodies.

Keep the app's `Referrer-Policy: strict-origin` response header at the proxy. It hides URL paths and query strings but preserves the site address for form security checks. Do not replace it with `no-referrer`: browsers can then send `Origin: null` for ordinary form posts, which the app rejects. See [how referrer policy affects the Origin header](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/Referrer-Policy#effect_on_the_origin_header). Reload open pages after changing this policy.

## Shared broker secret

The broker secret authenticates requests between the app and daemon. Both processes read the same file at startup. Create it before you start either process. These commands create the file only if it is missing:

```sh
umask 077
mkdir -p demo/privatefeed/.secrets
if [ ! -e demo/privatefeed/.secrets/demo-broker-token ]; then
  (set -C; openssl rand -hex 32 > demo/privatefeed/.secrets/demo-broker-token)
fi
```

Keep the existing secret if the file is present. The commands do not overwrite it or change its permissions. A new file has mode `0600`. The broker secret is not a PDS password or a schema publisher credential.

The repository ignores `.secrets/` and `data/`. Keep secrets, SQLite files, archive files, and backups out of source control. If you select other paths, add equivalent ignore rules before use. Keep both data sets across restarts. Coordinate secret changes and restart both processes after rotation.

## OAuth client modes

The demo supports public and confidential OAuth clients. Local Go processes default to confidential mode. A confidential client proves its identity with an app signing key.

Public mode does not use an app signing key. To select public mode, set the environment variable before startup:

```sh
export DEMO_OAUTH_CLIENT_MODE=public
```

This variable works with local Go processes and Docker Compose. The matching app flag is `--oauth-client-mode=public`. An explicit flag takes priority over the environment variable.

On the first confidential startup, the app creates a P-256 signing key in its private SQLite database. It reuses that key across restarts. Keep the app data directory or Compose app volume and protect its backups. The key is separate from the broker secret and user session keys. An invalid saved key stops startup. The app does not silently replace it or switch to public mode.

If the saved confidential mode has no signing key, startup also stops. Restore the matching app database from a protected backup. Do not delete the saved key to generate a replacement.

The confidential metadata response includes only the public signing key. OAuth requests use `private_key_jwt`, which authenticates the app with a signed proof. Each successful authorization response to space-sync also includes a fresh proof for the space authority. Public mode publishes no client keys and omits that proof.

To change modes, stop the app, change `DEMO_OAUTH_CLIENT_MODE`, and restart the app. Use `public` to return to public mode. A mode change clears saved grants, browser sessions, and pending sign-ins. Users must sign in again. It keeps posts, spaces, membership decisions, synchronization progress, and the signing key. Restart space-sync with the app to request new authorization.

Docker Compose defaults to public mode. Set `DEMO_OAUTH_CLIENT_MODE=confidential` before startup to use confidential mode with Compose.

The authorization server can cache client metadata. Separate metadata URLs keep a previous mode or signing key from changing how it authenticates the current client. A confidential client's URL stays the same while its saved signing key stays the same. Only the active client's metadata URL is served. The old `/oauth-client-metadata.json` route is no longer used.

The first startup after this client identity update clears existing sign-ins, pending sign-ins, and saved grants. Users must sign in again. It keeps posts, spaces, synchronization progress, and the saved signing key. Clearing local grants does not revoke tokens already issued by upstream servers. Use the account provider's controls if you need to revoke that consent.

Confidential mode authenticates the app. It does not change who can read posts or add end-to-end encryption.

## Publish Lexicons before login

A Lexicon defines a record or space schema. An NSID names that schema. Publish both Lexicons before you start OAuth login. Without publication, the PDS can reject login with `invalid_scope` and `Unable to retrieve space declarations`.

This deployment uses `rehab.syndrome.privatefeed` for spaces and `rehab.syndrome.privatepost` for posts. Their namespace domain is `syndrome.rehab`. You need control of its DNS and an account that can publish repository records. The publisher can use a different PDS from the app's Spaces-capable PDS. This repository supplies neither publisher credentials nor DNS access.

Use [publish-lexicons.sh](publish-lexicons.sh) to prepare and publish both schemas. It requires Bash, `jq`, and `goat`. It finds `goat` on `PATH` or at `~/go/bin/goat`. Set `GOAT` to another executable path if needed. The app does not need to be running.

The script uses the current `goat` login. If you are not logged in, replace `publisher.example` below with your schema publisher's handle. Run these commands in Bash. Use an app password rather than your main account password:

```sh
read -r -s -p 'Publisher app password: ' GOAT_PASSWORD
printf '\n'
GOAT_PASSWORD="$GOAT_PASSWORD" "$HOME/go/bin/goat" account login --username publisher.example
unset GOAT_PASSWORD
```

Goat stores the app password and tokens in its local state file. Protect that file. The publishing script does not read the password or token file itself.

Preview the public records without login, network access, or publication:

```sh
demo/privatefeed/publish-lexicons.sh --dry-run
```

Review the JSON before publishing. The next command creates or replaces both schema records at their fixed record keys:

```sh
demo/privatefeed/publish-lexicons.sh
```

The script prints the logged-in publisher's DID and the required DNS TXT records. With the default names, add `_lexicon.syndrome.rehab` with value `did=<publisher-DID>` from that output. The value includes the full DID, so a PLC DID value starts with `did=did:plc:`. An `_atproto` handle record does not replace it. The script does not change or check DNS. Make sure that the PDS can resolve the TXT record and fetch the published schemas before app login.

The script uses local templates and defaults to the two schema names above. Export `DEMO_SPACE_TYPE` and `DEMO_POST_COLLECTION` to use other names. Use the same values as the app. The script does not load `.env` or execute `run.sh`.

Goat v0.2.7's Lexicon publisher does not accept the draft `space` schema type. The script uses `goat xrpc` with `com.atproto.repo.putRecord` instead. It follows the [Lexicon publication and resolution specification](https://atproto.com/specs/lexicon#lexicon-publication-and-resolution), adds `$type`, and publishes these public records:

| Schema | Collection | Record key (`rkey`) and JSON `id` |
| --- | --- | --- |
| Space | `com.atproto.lexicon.schema` | `rehab.syndrome.privatefeed` |
| Post | `com.atproto.lexicon.schema` | `rehab.syndrome.privatepost` |

Each JSON `id` must match its record key, without a fragment such as `#main`. Both records use `$type` equal to `com.atproto.lexicon.schema`, not their individual NSIDs. With your full publisher DID in place of `<publisher-DID>`, their addresses are:

```text
at://<publisher-DID>/com.atproto.lexicon.schema/rehab.syndrome.privatefeed
at://<publisher-DID>/com.atproto.lexicon.schema/rehab.syndrome.privatepost
```

For manual publication, obtain the schema JSON from the app's `/lexicons/<nsid>.json` routes or use `demo/privatefeed/lexicons/space.json` and `demo/privatefeed/lexicons/post.json`. Replace all template placeholders with the configured schema names and add the top-level `$type` field. The script performs these steps for you.

A Cloudflare tunnel or another HTTPS proxy does not register schemas. Serving JSON under `/lexicons/` does not register them either. DNS and repository publication are separate steps. If you change either schema name, publish the matching declarations and use separate app and daemon data. Do not delete the previous data to change namespaces.

## Run with Docker Compose

The [`compose.yaml`](compose.yaml) in this directory starts services named `app`, `space-sync`, and `cloudflared`. It builds both Go programs into the `space-sync-demo:local` image. Its build context is the repository root. The tunnel uses `cloudflare/cloudflared:2026.10.0`. Create the broker secret above before startup.

Compose sets its own deployment values. It does not source or execute `run.sh`. That script ends with `go run`, so do not execute it to load Compose configuration.

Create a [remotely managed Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/get-started/create-remote-tunnel/). In Cloudflare, add these published application routes in this order:

| Order | Hostname | Path | Service |
| --- | --- | --- | --- |
| 1 | `syndrome.rehab` | `^/\.well-known/did\.json$` | `http://app:3004` |
| 2 | `syndrome.rehab` | `^/xrpc/com\.atproto\.space\.(notifyWrite|notifySpaceDeleted)$` | `http://app:3004` |
| 3 | `syndrome.rehab` | All paths | `http://app:3000` |

The first two rules send the DID document and signed callbacks directly to the daemon. Keep them before the app rule. If you override `DEMO_PUBLIC_URL`, use its hostname in all three rules. For a separate `SPACE_SYNC_PUBLIC_ORIGIN`, route all paths for that hostname to `http://app:3004` instead. Keep the app hostname's general route at `http://app:3000`. Do not add a login challenge to the document or callback routes.

Export the daemon's public origin and tunnel token before startup:

```sh
export SPACE_SYNC_PUBLIC_ORIGIN='https://syndrome.rehab'
export CLOUDFLARE_TUNNEL_TOKEN='<your tunnel token>'
```

Compose rejects an unset or empty `SPACE_SYNC_PUBLIC_ORIGIN` or `CLOUDFLARE_TUNNEL_TOKEN` before it starts any service. The tunnel token is not the broker secret or a Cloudflare API key. Keep it out of source control. Compose starts the tunnel connector, but it does not create the tunnel or change its DNS or published routes.

Export these values before startup, or put them in a repository-root `.env` file. Exported shell values take priority over `.env` values. Compose accepts these deployment settings:

| Environment variable | Compose default |
| --- | --- |
| `DEMO_PDS_URL` | `https://spaces-alpha.host.bsky.network/` |
| `DEMO_PUBLIC_URL` | `https://syndrome.rehab` |
| `DEMO_OAUTH_CLIENT_MODE` | `public` |
| `DEMO_SPACE_TYPE` | `rehab.syndrome.privatefeed` |
| `DEMO_POST_COLLECTION` | `rehab.syndrome.privatepost` |
| `SPACE_SYNC_PUBLIC_JETSTREAM_URL` | `https://jetstream.us-east.bsky.network/` |
| `DEMO_HTTP_PORT` | `3000` |
| `DEMO_NOTIFICATION_PORT` | `3004` |
| `SPACE_SYNC_PUBLIC_ORIGIN` | Required |

The PDS and public app URLs must be HTTPS roots without a port, credentials, a path, a query, or a fragment. Keep `DEMO_PUBLIC_URL` set to the public HTTPS hostname, not the private proxy target. Namespace changes require matching publication and separate data as described above.

Set `SPACE_SYNC_PUBLIC_ORIGIN` explicitly, even when the daemon shares `DEMO_PUBLIC_URL`. There is no fallback to the app URL. The daemon serves the DID document itself, so reserve that path for the daemon when sharing an origin.

If saved app data uses the previous hostname, keep that project and its volumes unchanged. Start this hostname with a separate Compose project and a free host port. The app rejects a public URL that differs from its saved configuration.

If an existing `go run` process uses host port 3000, stop that process yourself before you start Compose. To keep it running, select another host port first:

```sh
export DEMO_HTTP_PORT=3001
```

`DEMO_HTTP_PORT` changes only the host port. Keep the Cloudflare service URL at `http://app:3000`, even if you change that port. Do not use `127.0.0.1` as the tunnel target because `cloudflared` runs in its own container. Keep the DID document and callback routes before the app route in Cloudflare.

Start all three containers from the repository root:

```sh
docker compose -f demo/privatefeed/compose.yaml up --build -d
docker compose -f demo/privatefeed/compose.yaml logs -f app space-sync cloudflared
```

Keep the tunnel token and the same overrides set for later Compose commands. Open the public HTTPS app URL only after you finish Lexicon publication. New Compose data requires a new login.

The app and daemon share the app container's network. The app reads the private archive at `http://127.0.0.1:3002` and opens its WebSocket at `http://127.0.0.1:3003`. Both listeners bind only to loopback. The daemon callback listener binds to `0.0.0.0:3004`. Compose publishes the app and callback ports only on host loopback for a local proxy. Cloudflare reaches them at `http://app:3000` and `http://app:3004`. Do not publish or proxy ports 3002 or 3003.

The app and daemon mount `demo/privatefeed/.secrets/demo-broker-token` read-only at `/run/secrets/demo-broker-token`. Their image runs as root to read the unchanged host-owned `0600` file and initialize the named volumes. Compose does not change host secret permissions or ownership. Keep the broker secret in the file, not in an environment variable. Only `cloudflared` receives the tunnel token. It does not mount the broker secret or either data volume.

Compose creates two persistent named volumes. The `demo-data` volume mounts at `/data/demo` for app state. The `space-sync-data` volume mounts at `/data/archive` for the daemon archive. Docker prefixes these names with the Compose project name. These volumes start with separate state and do not mount or migrate your existing `data/` directories.

Keep the app volume and its matching archive volume together. Keep the same Compose project name across restarts. Moving the Compose file changes the default project name to `privatefeed`. If you used the root Compose file, pass its previous project name with `-p` to reuse those volumes. For a different namespace or other bound configuration, use `docker compose -f demo/privatefeed/compose.yaml -p another-feed up --build -d`. Select a free host port or stop the old project first. Keep the original volumes for their original configuration.

Stop all three containers without deleting their data:

```sh
docker compose -f demo/privatefeed/compose.yaml stop
```

To resume them with the same volumes, run `docker compose -f demo/privatefeed/compose.yaml up -d`. Do not run `docker compose -f demo/privatefeed/compose.yaml down -v` if you need the data. The `-v` flag deletes the named volumes.

## Run with local Go processes

These commands keep the app and daemon on the same host. They do not use the Compose volumes. Create the shared secret as described above. If existing local data uses different bound configuration, select separate app and daemon data directories before you run these commands.

Create private data directories and set the app configuration:

```sh
umask 077
mkdir -p data/demo data/demo-space-sync
export DEMO_PDS_URL='https://spaces-alpha.host.bsky.network/'
export DEMO_PUBLIC_URL='https://syndrome.rehab'
export DEMO_BROKER_TOKEN_FILE="$PWD/demo/privatefeed/.secrets/demo-broker-token"
export DEMO_SPACE_TYPE='rehab.syndrome.privatefeed'
export DEMO_POST_COLLECTION='rehab.syndrome.privatepost'
export SPACE_SYNC_PUBLIC_ORIGIN="$DEMO_PUBLIC_URL"
```

For another deployment, replace the PDS URL, public URL, and both published schema names. Set `DEMO_DATA_DIR` if you select another app data directory. Change the daemon's `--data-dir` below to its matching archive directory. The PDS and public app URLs must be HTTPS roots. The private daemon URL can use loopback HTTP.

All app flags have environment equivalents. An explicit flag takes priority over its environment variable. These are native app defaults, not the Compose defaults:

| Flag | Environment variable | Default |
| --- | --- | --- |
| `--listen` | `DEMO_LISTEN` | `127.0.0.1:3000` |
| `--pds-url` | `DEMO_PDS_URL` | Required |
| `--public-url` | `DEMO_PUBLIC_URL` | Required |
| `--oauth-client-mode` | `DEMO_OAUTH_CLIENT_MODE` | `confidential` |
| `--space-sync-url` | `DEMO_SPACE_SYNC_URL` | `http://127.0.0.1:3002` (archive) |
| `--space-sync-app-url` | `DEMO_SPACE_SYNC_APP_URL` | `http://127.0.0.1:3003` |
| `--broker-token-file` | `DEMO_BROKER_TOKEN_FILE` | Required |
| `--data-dir` | `DEMO_DATA_DIR` | `./data/demo` |
| `--space-type` | `DEMO_SPACE_TYPE` | `com.example.privatefeed` |
| `--post-collection` | `DEMO_POST_COLLECTION` | `com.example.privatepost` |

Start the app in the terminal with the exports above:

```sh
go run ./demo/privatefeed
```

Keep the reverse proxy running. OAuth servers and space authorities must reach the public app hostname. Open that HTTPS address rather than the loopback app URL.

In another terminal at the repository root, start the daemon. Set its public origin to the app origin, or your separate daemon origin:

```sh
export SPACE_SYNC_PUBLIC_ORIGIN='https://syndrome.rehab'
export SPACE_SYNC_PUBLIC_JETSTREAM_URL='https://jetstream.us-east.bsky.network/'
go run ./cmd/space-sync \
  --app-listen 127.0.0.1:3003 \
  --notification-listen 127.0.0.1:3004 \
  --public-origin "$SPACE_SYNC_PUBLIC_ORIGIN" \
  --listen 127.0.0.1:3002 \
  --broker-token-file "$PWD/demo/privatefeed/.secrets/demo-broker-token" \
  --public-jetstream-url "$SPACE_SYNC_PUBLIC_JETSTREAM_URL" \
  --data-dir ./data/demo-space-sync
```

Keep the default historical backfill enabled. Do not add `--relay-only` if you need existing posts. The daemon also accepts `SPACE_SYNC_BROKER_TOKEN_FILE` and `SPACE_SYNC_DATA_DIR` for the corresponding flags.

Keep the app database and its matching daemon archive together across restarts. The app's saved stream position belongs to that archive. Do not replace the archive with an empty directory while retaining the old app database.

The app binds saved data to the PDS URL, public app URL, and both schema names. If one changes, use separate app and archive data directories. The app also rejects a saved cursor that names a different daemon URL.

## Use the pages

Open the public app URL and sign in through OAuth. Use an account on the configured PDS. The app rejects accounts whose PDS does not match the configured PDS.

Each author gets one space with the key `self`. The app creates it automatically after a successful sign-in when the account has no space. If creation cannot be confirmed, the timeline shows a `Create my space` button as a fallback. This demo creates posts but does not delete them. Posts contain text only, with a limit of 280 Unicode characters. Writes go to the PDS first. The current view includes at most 100 posts.

Do not delete the native space. Native space deletion is permanent for this demo. The app refuses to recreate its deleted address.

Reload the page after synchronization brings each write into the local view. The app shows a pending notice while writes await archive updates.

The pages use these routes:

- `/` shows your posts and posts that you can read.
- `/authors/{did}` shows one author's posts, subject to access rules.
- `/allowlist` lets an author add or remove readers.

The allowlist controls native space membership. Both read and write policies use the native member list. The owner has read and write access. Approved readers have read access only. Adding a reader does not permit that reader to post in the author's space.

The `com.atproto.simplespace.defs#open` app-access policy permits this app in either OAuth mode. It does not permit public access to posts. Native membership still controls read and write access.

Before it serves posts, the app reads the space authority's current member list through the owner's saved OAuth grant. A grant is saved user consent and its credentials. If the owner grant is unavailable or the app cannot establish permission, it withholds the posts.

## Availability and privacy limits

The demo uses only owner grants for background synchronization. It does not fall back to a reader's grant. The owner must retain a usable grant for both synchronization and protected page access. A reader's valid login cannot replace an unavailable owner grant.

Closing the owner's browser does not end saved consent. Saved grants also survive browser cookie expiry. Browser cookies last 30 days and use `HttpOnly`, `Secure`, and `SameSite=Lax`. New consent replaces earlier consent for that account and signs out its earlier browser sessions.

Owner logout invalidates saved consent before attempting upstream revocation. Revoked consent, expired credentials that cannot refresh, or insufficient scope can also stop access. Sign in again as the owner to restore usable consent. Previously issued upstream credentials do not necessarily stop working immediately after logout.

Logout also cancels pending sign-ins that started from that signed-in session. A delayed callback cannot restore its consent.

Removing a reader blocks later app reads. If upstream removal fails or has an uncertain result, the app retains a local denial. The owner must resolve the membership change. An explicit successful re-add clears that local denial. Other apps still depend on the authority's actual membership.

Do not treat removal as erasure. It cannot retract prior responses, screenshots, downloads, backups, or retained archive records. The app hides posts from inactive or deleted accounts. The public account stream supplies those account status updates.

When an author's PDS account becomes active again, the app can need to reload old posts. To keep the demo small, it rebuilds the whole feed.

All feeds pause while the app rebuilds history from the daemon's archive. They show `Updating posts` instead of posts. Login, posting, and reader controls still work.

The pause duration varies with the archive size. If the rebuild fails, all feeds remain paused. Restart the app to retry an incomplete rebuild.

This demo provides access control, not end-to-end encryption. The PDS, space authority, app host, and daemon host can read post text. The demo does not encrypt its SQLite database or archive files. HTTPS protects traffic, not data already stored on those hosts. Protect disks and backups separately.
