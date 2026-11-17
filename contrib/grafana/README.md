# Grafana dashboard

`spacesync.json` is the operational dashboard for space-sync. It covers both
halves of the process:

- the **space-sync source** (`space_sync_*`): catalogue, authorization,
  notifications, repo sync, inventory, account feed, scheduler, and retries;
- the **shared Jetstream archive** (`jetstream_*`): ingest, segments, live
  subscribers, `getBlock`, compaction, and storage headroom;
- the Go runtime and process metrics (`go_*`, `process_*`).

The dashboard expects a Prometheus scrape of the private debug listener.
It is a single-process deployment, so there is no leader or pod filter.

## Prerequisites

Start space-sync with a debug listener:

```sh
go run ./cmd/space-sync \
  --notification-listen :3004 \
  --public-origin https://notifications.example \
  --broker-token-file /path/to/broker-secret \
  --public-jetstream-url https://jetstream.us-east.bsky.network/ \
  --listen 127.0.0.1:3002 \
  --data-dir ./data/space-sync \
  --debug-listen 127.0.0.1:6060
```

or set `SPACE_SYNC_DEBUG_LISTEN=127.0.0.1:6060`. The public listener does not
expose metrics.

Use your daemon's public HTTPS DNS origin for `--public-origin` or `SPACE_SYNC_PUBLIC_ORIGIN`.
Nondefault ports are not supported by the current DID resolver.
The daemon derives `did:web:notifications.example#space-sync` from the example origin.
Route `/xrpc/com.atproto.space.confirmRegistration` and
`/xrpc/com.atproto.space.notifySpaceUpdate` to port 3004 through your HTTPS proxy.
Callbacks use per-space tokens in their JSON bodies. See the [suggested deployment](../../README.md#suggested-deployment).
The daemon serves its DID document automatically. Keep the shared app control and archive listener private, along with the debug listener.

Example scrape config:

```yaml
scrape_configs:
  - job_name: space-sync
    static_configs:
      - targets: ['space-sync-host:6060']
```

The Docker Compose demo runs space-sync in the app container's network
namespace, so the debug listener is loopback-only there. Scrape it from a
Prometheus sidecar joined to the same namespace
(`network_mode: service:app`), or run space-sync outside Compose with a
reachable private address.

## Importing

Grafana → Dashboards → New → Import → upload `spacesync.json` (or paste it),
then pick the Prometheus data source. The dashboard has `job` and `instance`
variables, so one instance can cover several deployments from one Prometheus.
For provisioned setups, put the file in a
[dashboard provider](https://grafana.com/docs/grafana/latest/administration/provisioning/#dashboards)
directory instead.

## Layout

| Row | What it answers |
|---|---|
| Overview | phase, selected/completed spaces, live workers, source errors, retry queue, account feed and lag, refresh/append throughput, subscribers, disk headroom, process size |
| Source & catalogue | phase timeline, selected/known/completed spaces, outstanding hints and deletions, refresh results and latency, reconcile results, scheduler and receipt backlog |
| Authorization & workers | active credentials and notification registrations, acquisition outcomes and latency, provider calls, credential exchanges and rejections, registration latency, rate-limit and permit waits |
| Receiver | public callbacks with per-space tokens by endpoint, private HTTP status traffic and latency, durable receipt batches and admission latency, deletions/withdrawals, enrollment hints from the app WebSocket |
| Repo sync & inventory | oplog vs snapshot refreshes, refresh latency, snapshot reasons, oplog/snapshot volume, published archive events, inventory passes and latency, maintenance passes |
| Account stream | received/applied events, cursors and lag, dropped receipts, reconnects/errors, replay-gap recovery, PDS status checks, deletions, drain latency, freshness |
| Archive & storage | append throughput, validation drops and writer errors, segments/blocks, readable log and sequence gaps, subscribers/egress, `getBlock`, compaction, tombstones, disk free |
| Process & Go runtime | CPU, RSS, goroutines, file descriptors, heap and GC |

Counters with bounded label sets (for example `notifications_total{endpoint,result}`
and `repo_refreshes_total{kind,result}`) only appear after their first event.
That is expected: a fresh process has no notification or refresh series until
it does work. Panels that need a stable zero use `or vector(0)` where it makes
sense.

## Adding panels

Keep the `datasource`, `job`, and `instance` template variables intact. Source
metric names are documented in
[`spacesync/metrics.go`](../../spacesync/metrics.go); archive metric names are
declared under `jetstream/internal/`. Prefer bounded labels
(`result`, `kind`, `state`, `endpoint`, `code`) — never label by space, DID, or
repo, or the series count will grow with the user population.

## Cardinality

Every source label is a closed enum owned by the process. There are no space,
DID, repo, host, or grant labels. Two deliberate choices keep the series count
flat:

- receiver HTTP metrics use `endpoint` and status `code`; the request method is
  kept in logs, not metric labels, so a client cannot mint one histogram per
  arbitrary method token;
- authorization failure states are normalized to the known state enum, with
  unknown states collapsing to `other`.

The worst-case series count is roughly 1,100 across all source metrics
(dominated by histogram buckets), before the Jetstream archive metrics.

