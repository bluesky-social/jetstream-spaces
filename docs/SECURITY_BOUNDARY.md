# Security and Network Boundaries

`jetstream-spaces` separates background synchronization from application auth and viewer access policy.

## Trust boundary between the app and `jetstream-spaces`

- **Secrets that stay in the app**: User OAuth access tokens, refresh tokens, DPoP keys, and confidential client signing keys remain in the app. They are never sent to `jetstream-spaces`.
- **Delegated read credentials**: When `jetstream-spaces` needs to read a space in the app's catalogue, it sends `getAuthorization` over the `/app` control WebSocket. The app uses an eligible saved OAuth session to mint a single-use read delegation (plus a client attestation if confidential), and `jetstream-spaces` exchanges that delegation at the space authority for its own read credential.
- **No viewer access enforcement in `jetstream-spaces`**: The local archive and `/xrpc/network.bsky.jetstream.spaces.subscribeEvents` stream combine records across all spaces tracked by the app. Event filters select which collections, DIDs, or space types a consumer receives, but they are not viewer access checks. The app must enforce current space membership and visibility rules before returning data or blobs to a signed-in user.

## Network listeners

`jetstream-spaces` exposes two HTTP listeners with different trust levels, plus an optional private debug listener:

| Flag / Env | Default | Exposure | Purpose |
| --- | --- | --- | --- |
| `--addr` (`JETSTREAM_SPACES_ADDR`; formerly `--listen`) | `127.0.0.1:3002` | Private (backend only) | `/app` control WebSocket, archive HTTP routes, `/xrpc/network.bsky.jetstream.spaces.subscribeEvents`, and `/xrpc/network.bsky.jetstream.spaces.getStatus`. |
| `--notification-listen` (`JETSTREAM_SPACES_NOTIFICATION_LISTEN`) | `:3004` | Public (behind HTTPS reverse proxy) | Registration confirmation and token-authenticated callbacks from space authorities. |
| `--debug-addr` (`JETSTREAM_SPACES_DEBUG_ADDR`) | disabled | Private (backend only) | Prometheus `/metrics` endpoint. |

### Private listener isolation

Never expose `--addr` (`3002`) or `--debug-addr` (`6060`) to the public internet.

- On a single host, keep `--addr` bound to loopback (`127.0.0.1:3002`).
- In Docker or Compose, either publish `-p 127.0.0.1:3002:3002` to host loopback only, or keep port `3002` unexposed on the host and let your app container connect over the internal Compose network (`http://jetstream-spaces:3002`).
- If `--addr` or `--debug-addr` binds a non-local or unspecified address (such as `:3002` or `0.0.0.0:3002`), `jetstream-spaces` logs a startup warning reminding the operator to rely on firewall or container network isolation.

### Public notification listener and reverse proxy

`--public-origin` (`JETSTREAM_SPACES_PUBLIC_ORIGIN`) must be a fixed HTTPS origin on the default port (443). `jetstream-spaces` passes this URL to `com.atproto.space.authorizeSpaceSync` as its notification endpoint.

Route these paths to `--notification-listen` (`:3004`) through your HTTPS reverse proxy without adding proxy login challenges:

- `POST /xrpc/com.atproto.space.confirmRegistration`
- `POST /xrpc/com.atproto.space.notifySpaceUpdate`

The authority confirms registration with a challenge and includes a separate secret token for each space in callback bodies.

For example, with Caddy on a dedicated callback hostname:

```caddyfile
sync.boards.example {
    @callbacks {
        method POST
        path /xrpc/com.atproto.space.confirmRegistration /xrpc/com.atproto.space.notifySpaceUpdate
    }
    handle @callbacks {
        reverse_proxy 127.0.0.1:3004
    }
    handle {
        respond 404
    }
}
```

If `jetstream-spaces` shares a hostname with your app, route those two callback paths to `:3004` and all other paths to the app. Keep `--public-origin` and `--data-dir` stable across restarts (the data directory holds the secret used to derive per-space notification tokens).

## Shared broker secret

The `/app` control WebSocket (`jetstreamspaces.app.v1`) authenticates the app with `Authorization: Bearer <secret>`, read from `--broker-token-file` (`JETSTREAM_SPACES_BROKER_TOKEN_FILE`) at startup.

- The token must be non-empty printable ASCII (bytes `33..126`, no whitespace).
- Restrict file permissions (`0600`), keep it out of version control and logs, and restart both the app and `jetstream-spaces` when rotating it.
- `jetstream-spaces` allows at most one active `/app` connection at a time (rejecting concurrent connections with HTTP `409`).

## Suggested deployment

Run one app backend and one `jetstream-spaces` process per archive volume, with one active writer for that volume and one active `/app` control connection. The app owns OAuth sessions, its database, and viewer access rules; `jetstream-spaces` owns synchronization state and the private archive.

```mermaid
flowchart LR
    Browser --> Proxy[HTTPS reverse proxy]
    Authority[Space authorities] --> Proxy
    subgraph Host[Application host / private network]
        Proxy -->|App routes| App[App backend]
        Proxy -->|Two callback routes| Notify[jetstream-spaces :3004]
        App -->|Control and events on :3002| Sync[jetstream-spaces]
        Notify --> Sync
        Sync --> Disk[(Persistent archive volume)]
    end
    Sync -->|Authorized reads| PDS[Users' PDSes and space authorities]
    Sync -->|Account events| Jetstream[Public Jetstream]
```

Persist and back up the archive volume (`--data-dir`) and the app's OAuth/database storage separately. Restore the daemon's complete data directory so that checkpoints and notification tokens stay consistent. Allow outbound HTTPS to PDSes, space authorities, identity services, and the public account-event source. If a gap exceeds 72 hours, the daemon lists the full writer set before resuming.
