# PgPulse

A production-grade, multi-tenant API analytics platform built on PostgreSQL 16.
Ingest API request events per tenant, then query overview / endpoint /
latency / error / timeseries analytics all tenant-isolated by Row-Level
Security and scaled with partitioning, a lag-aware read replica, PgBouncer, and
incremental 1-minute / 1-hour rollups.

## What is this, in plain terms?

PgPulse answers one question for a backend team: **"how are my API endpoints
doing?"** how much traffic, how many errors, how slow.

It works like a fitness tracker for your API. PgPulse can't see your traffic on
its own; your application **reports** each request to it ("`/checkout` returned
200 in 42ms"). PgPulse stores those records and lets you query analytics over
them total requests, error rates, slowest endpoints, latency percentiles,
traffic over time.

It's the same idea as Datadog / New Relic / Stripe's API dashboards, scoped to
API request analytics, and built to serve **many separate customers (tenants)**
at once, each fully isolated from the others.

Key points to understand before using it:

- **It's a backend service (an API), not a tracking script.** Reporting happens
  on *your server*, not in a visitor's browser. That makes it accurate,
  private, and usable from any backend language.
- **A tenant = one customer/project.** Each tenant gets an `api_key` that both
  authenticates ingest and scopes every analytics query to that tenant's data.
- **Two kinds of traffic:** *writes* (your server reporting events) and *reads*
  (you querying analytics). Writes go to the primary database; reads are served
  from a read replica so heavy dashboards never slow down ingestion.
- **There is no built-in UI.** You interact over HTTP from your own code, a
  script, or a dashboard you build on top. The `curl` examples below are just
  the simplest way to see it work.

## How would I use this on my own website / app?

Three steps. The only real integration work is step 2.

**1. Get a tenant + API key** (see [Try it](#try-it) below). Store the key as a
secret in your server's environment never in browser code.

**2. Make your app report each request to PgPulse.** Add a small hook in your
backend that fires after every response. Example for an Express/Node app the
idea is identical in any framework (Django, Rails, Go, etc.): on each request,
send one HTTP POST.

```javascript
// runs on every request to YOUR app
app.use((req, res, next) => {
  const start = Date.now();
  res.on('finish', () => {
    // fire-and-forget; never let analytics break your site
    fetch('http://localhost:3000/v1/events', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-api-key': process.env.PGPULSE_API_KEY, // your secret key
      },
      body: JSON.stringify({
        endpoint: req.path,             // "/checkout"
        method: req.method,             // "POST"
        status_code: res.statusCode,    // 200, 500, ...
        latency_ms: Date.now() - start, // how long it took
      }),
    }).catch(() => {});
  });
  next();
});
```

For high traffic, buffer events and send them in bulk to `/v1/events/batch`
(up to 1000 per request) instead of one at a time. Ingest is asynchronous: the
API answers `202 Accepted` once events are in the in-memory buffer, and a
background flush writes them with binary `COPY`. See
[Buffered ingest](#buffered-ingest).

**3. Query your analytics** whenever you want insight directly, on a
schedule, or from a dashboard you build. See the analytics calls under
[Try it](#try-it). You'll learn things like "`/checkout` has a 12% error rate"
or "my p99 latency on `/search` is 2s."

> Note on browsers: the `x-api-key` is a server-side secret and must not be
> embedded in browser JavaScript (anyone could read it in DevTools). To build a
> human-facing dashboard, put a login/session layer in front and have *your
> server* call these endpoints keep the key on the server. (Not included in
> this project; flagged intentionally.)

## Stack

- **API:** Node.js + Fastify + TypeScript (no Express, no ORM)
- **DB:** PostgreSQL 16 RANGE-partitioned events, RLS, BRIN/partial/covering/
  GIN indexes, incremental `rollup_1m` / `rollup_1h` tables
- **Query layer:** `pg` (node-postgres), parameterized everywhere, no `SELECT *`
- **Pooling:** PgBouncer in transaction mode
- **Scheduling:** pg_cron (hourly daily-partition safety net); rollups and the
  partition manager (archives expired partitions) run in the app
- **Alerts:** app-side evaluator + outbox dispatcher coordinated with
  `FOR UPDATE SKIP LOCKED` leases (no queue lib, no Redis)
- **Observability:** pg_stat_statements, replica lag and read-router state via `/health`
- **Tests:** Vitest (unit) + supertest (integration)

## Architecture

```mermaid
flowchart LR
  client([Client app<br/>x-api-key]) --> app[Fastify API :3000]
  op([Operator<br/>Bearer token]) -->|/internal/db-health| app
  app -->|writes, auth<br/>txn pooling| bouncer[PgBouncer :6432]
  bouncer --> primary[(Postgres primary<br/>RLS, RANGE partitions,<br/>pg_cron, pg_stat_statements)]
  app -->|analytics reads| replica[(Streaming replica<br/>hot standby)]
  primary -->|WAL stream| replica
  primary -.->|every minute| cron{{pg_cron:<br/>alerts, MV refresh,<br/>partition pre-create}}
  app -->|webhook worker 60s| hooks([Tenant webhooks<br/>https only])
```

Text version:

```
                   ┌──────────────┐  writes   ┌────────────┐   ┌──────────────┐
 client ──x-api-key──▶  Fastify   ├──────────▶│ PgBouncer  ├──▶│  Postgres    │
                   │   app :3000  │  (txn pool):6432        │   │  primary     │
                   │              │           └────────────┘   │  pg_cron +    │
                   │              │  reads                     │  pg_stat_stmts│
                   │              ├───────────────────────────▶│  (streaming) │
                   └──────────────┘  analytics                 └──────┬───────┘
                                       │                               │ WAL
                                       ▼                        ┌──────▼───────┐
                                   read replica  ◀──────────────│  replica     │
                                                                └──────────────┘
```

## Quick start

```bash
cp .env.example .env
docker compose up -d --build      # postgres, replica, pgbouncer, migrate, app
curl -s localhost:3000/health | jq
```

`migrate` runs once on startup and applies `migrations/*.sql` in order via a
direct (session-mode) connection. The app then serves on :3000.

<a id="try-it"></a>
### Try it

```bash
# create a tenant -> returns api_key (shown once)
KEY=$(curl -s -XPOST localhost:3000/v1/tenants \
  -H 'content-type: application/json' -d '{"name":"acme","plan":"pro"}' \
  | jq -r .api_key)

# ingest
curl -s -XPOST localhost:3000/v1/events -H "x-api-key: $KEY" \
  -H 'content-type: application/json' \
  -d '{"endpoint":"/api/login","method":"POST","status_code":200,"latency_ms":42}'

# batch (up to 1000; add "idempotency_key" per event to make retries safe)
curl -s -XPOST localhost:3000/v1/events/batch -H "x-api-key: $KEY" \
  -H 'content-type: application/json' \
  -d '{"events":[{"endpoint":"/x","method":"GET","status_code":500,"latency_ms":9}]}'

# analytics (tenant-scoped; replica while lag <= 2s, primary otherwise)
curl -s "localhost:3000/v1/analytics/overview"   -H "x-api-key: $KEY"
curl -s "localhost:3000/v1/analytics/endpoints?limit=5" -H "x-api-key: $KEY"
curl -s "localhost:3000/v1/analytics/errors"     -H "x-api-key: $KEY"
curl -s "localhost:3000/v1/analytics/timeseries?granularity=hour" -H "x-api-key: $KEY"
```

<a id="demo"></a>
## 60-second demo: lock contention in `/internal/db-health`

A self-contained sandbox plus a load simulator, so the diagnostics endpoint has
real blocking chains to report. It runs next to the main stack (own compose
project, volume and port `5433`). Needs Docker and Node 20+.

```bash
# 1. Postgres 16 with pg_stat_statements, all migrations, 5 tenants / 300k events (~20 s first run)
docker compose -f docker-compose.demo.yml up -d --build --wait
npm install

# 2. The app, connected as the least-privilege monitoring role (see below)
PRIMARY_DATABASE_URL=postgres://pgpulse_monitor:pgpulse_monitor_secret@localhost:5433/pgpulse INTERNAL_API_TOKEN=demo-token PORT=3100 npm run dev     # leave running

# 3. In another terminal: blocking chains, seq scans, idle-in-transaction sessions, query bursts
npm run simulate -- --duration 60

# 4. In a third terminal, while step 3 runs
curl -s -H "Authorization: Bearer demo-token" localhost:3100/internal/db-health | jq '.locks, .connections, .slow_queries.queries[:3]'
```

Expected `locks` while the simulator runs (pids and timings vary):

```json
{
  "ok": true,
  "blocked_sessions": 4,
  "deadlock_suspected": false,
  "root_blockers": [
    { "pid": 2565, "application_name": "pgpulse-sim:lock-holder", "state": "idle in transaction",
      "blocked_count": 4, "max_wait_ms": 6210, "in_cycle": false, "query": "SELECT id FROM events WHERE id = $1 AND ingested_at = $2::timestamptz FOR UPDATE" }
  ],
  "waiters": [
    { "application_name": "pgpulse-sim:lock-middle", "direct_blockers": [2565], "root_blockers": [2565],
      "lock": { "locktype": "transactionid", "mode": "ShareLock", "relation": null }, "wait_ms": 6210 },
    { "application_name": "pgpulse-sim:lock-tail", "direct_blockers": [2566], "root_blockers": [2565],
      "lock": { "locktype": "transactionid", "mode": "ShareLock", "relation": null }, "wait_ms": 6050 }
  ]
}
```

`root_blockers` is the list to act on: the sessions at the head of a chain,
with how many sessions they hold up. Each waiter shows its direct blocker, the
root it ultimately waits on, the lock it is waiting for, and for how long.
`deadlock_suspected` turns true when sessions wait on each other in a cycle.

Query text in `locks` and `slow_queries` is normalized: string and numeric
literals become `$1` and `IN (...)` lists become `IN ($N)`, so tenant data does
not leave the database through diagnostics.

`npm run simulate -- --help` lists the options (`--scenarios locks,seqscan,idle,burst`,
`--waiters`, `--idle-sessions`, `--burst-workers`). The simulator only reads or
updates a row to itself inside transactions it rolls back, and refuses to run
against a non-local host unless `--allow-remote` is given. Stop it with Ctrl-C
and reset the sandbox with `docker compose -f docker-compose.demo.yml down -v`.

### PostgreSQL privileges for the diagnostics role

`/internal/db-health` only reads statistics views. Grant the app (or a separate
read-only role used for `PRIMARY_DATABASE_URL`) `pg_monitor`:

```sql
GRANT pg_monitor TO your_app_role;      -- PostgreSQL 10+
```

Without it, PostgreSQL hides other users' data rather than raising an error, so
the endpoint answers 200 with misleading results:

| View | Without `pg_monitor` (verified on PostgreSQL 16) |
|------|---------------------------------------------------|
| `pg_stat_activity` | other roles' sessions show `state` NULL and `query` = `<insufficient privilege>`; the lock tree cannot attribute their queries |
| `pg_stat_statements` | other roles' statements show `<insufficient privilege>` as their text |
| `pg_locks`, `pg_blocking_pids()` | still visible to every role |

`pg_monitor` includes `pg_read_all_stats` and `pg_read_all_settings`. It grants
no access to table data and no write access. The demo creates `pgpulse_monitor`
this way (`docker/demo/init-demo.sh`). The extension itself must be preloaded
(`shared_preload_libraries = 'pg_stat_statements'`) and created once with
`CREATE EXTENSION pg_stat_statements` by a superuser; the migrations do that.
If it is missing, only the `slow_queries` section reports an error.

Compatibility: the lock and statement queries are tested on PostgreSQL 12, 16 and
17. `pg_locks.waitstart` exists from 14; on older servers the wait time falls
back to the session's last state change.

## API

| Method | Path | Auth | Notes |
|--------|------|------|-------|
| POST | `/v1/tenants` | admin* | create tenant, returns `api_key` |
| GET  | `/v1/tenants/:id` | admin* | tenant info (no key) |
| POST | `/v1/tenants/:id/rotate-key` | admin* | rotate `api_key` |
| POST | `/v1/events` | x-api-key | single event |
| POST | `/v1/events/batch` | x-api-key | up to 1000, buffered, 202 Accepted |
| GET  | `/v1/analytics/overview` | x-api-key | totals, error rate, avg latency |
| GET  | `/v1/analytics/endpoints` | x-api-key | per-endpoint, sorted by count |
| GET  | `/v1/analytics/latency` | x-api-key | p50/p95/p99 over time |
| GET  | `/v1/analytics/errors` | x-api-key | breakdown by status + endpoint |
| GET  | `/v1/analytics/timeseries` | x-api-key | volume by hour/day |
| POST | `/v1/alerts/rules` | x-api-key | create an alert rule |
| GET  | `/v1/alerts/rules` | x-api-key | list the tenant's rules |
| DELETE | `/v1/alerts/rules/:id` | x-api-key | delete a rule (tenant-scoped) |
| GET  | `/v1/alerts/events` | x-api-key | recent fired alerts (`?limit=`) |
| GET  | `/health` | none | pool stats, replica lag, read-router state, slow queries |
| GET  | `/internal/db-health` | `Bearer $INTERNAL_API_TOKEN` | cache hit ratio, connections, replication lag, ingest buffer, top slow queries (normalized), blocked sessions and root blockers (404 unless the token is set; [demo](#demo)) |

Analytics endpoints take `?from=&to=` (ISO-8601, default last 24h).

\* The tenant admin routes are intentionally **unauthenticated in this
project** in production they must sit behind an operator auth layer (admin
JWT/mTLS). This is flagged, not silently shipped.

### Alerts

Tenants set threshold rules on live metrics; PgPulse sends a webhook when a rule
starts firing and when it resolves. Evaluator workers claim due rules with
`FOR UPDATE SKIP LOCKED` and a lease, so several app instances can run without
double-firing. Each transition is written to an `alert_outbox` table in the same
transaction as the state change, and a dispatcher delivers it with exponential
backoff and jitter, moving it to `dead` after `ALERT_MAX_ATTEMPTS`. Evaluation
now needs a running app instance (it no longer runs in pg_cron). See
[`docs/SCALING.md`](docs/SCALING.md) → "Alert System".

```bash
# alert when error_rate > 5% over 10 min on /api/checkout
curl -s -XPOST localhost:3000/v1/alerts/rules -H "x-api-key: $KEY" \
  -H 'content-type: application/json' -d '{
    "name":"High error rate on checkout",
    "metric":"error_rate", "operator":">", "threshold":5,
    "window_minutes":10, "endpoint_filter":"/api/checkout",
    "webhook_url":"https://your-site.com/webhook",
    "required_consecutive_breaches":3, "recovery_evaluations":2
  }'

curl -s localhost:3000/v1/alerts/rules  -H "x-api-key: $KEY"   # list rules
curl -s localhost:3000/v1/alerts/events -H "x-api-key: $KEY"   # fired alerts
```

Metrics: `error_rate` | `p95_latency_ms` | `request_volume`. Operators: `>` `<`.
Windows: 5/10/15/30/60 min. Webhook URLs must be `https://`.
`required_consecutive_breaches` (default 1) is how many consecutive evaluations
must breach before `FIRING`; `recovery_evaluations` (default 1) is how many clean
ones are needed before `RESOLVED`. Webhook payloads include `event_type`
(`FIRING`/`RESOLVED`) and `alert_event_id` for deduplication (delivery is
at-least-once).

## Development

```bash
npm install
npm run typecheck
npm test                 # unit tests; integration tests auto-skip without a DB

# run integration tests against the running stack
# (5432 may be taken by a host Postgres; the app uses PgBouncer :6432 anyway)
ADMIN_DATABASE_URL=postgres://pgpulse:pgpulse_secret@localhost:6432/pgpulse \
PRIMARY_DATABASE_URL=postgres://pgpulse:pgpulse_secret@localhost:6432/pgpulse \
REPLICA_DATABASE_URL=postgres://pgpulse:pgpulse_secret@localhost:5434/pgpulse \
npm test
```

Routes are thin (auth + validate + delegate); all logic lives in `*/service.ts`.

### Load test (k6)

```bash
npm run bench:k6           # 50 concurrent tenants, mixed ingest + analytics, 2 min
```

Runs the `grafana/k6` image against the app on `:3000` (see
[`benchmarks/README.md`](benchmarks/README.md)). Measured on a laptop
(i5-1135G7, Docker Desktop with 4 CPUs / 8 GB, everything in one VM), 1 M
seeded events, 50 tenants:

| scenario | throughput | ingest p95 | analytics p95 | errors |
|----------|-----------:|-----------:|--------------:|-------:|
| ingest only    | 207 req/s | 116 ms | - | 0 % |
| analytics only | 234 req/s | - | 25 ms | 0 % |
| mixed 70/30    | 213 req/s | 76 ms | 45 ms | 0 % |
| mixed, no think time | 410 req/s | 310 ms | 167 ms | 0 % |

The last row is saturation: ingest p95 passes 250 ms at about 410 req/s,
because each request is its own transaction. These are laptop baselines for
comparing changes, not production capacity.

### Seed + benchmark

```bash
# 1M realistic events across 3 tenants, then capture EXPLAIN ANALYZE
# before/after indexes. Run inside the app container (Linux node_modules),
# against the primary directly (session mode, not PgBouncer).
docker compose run --rm --no-deps \
  -e PRIMARY_DATABASE_URL=postgres://pgpulse:pgpulse_secret@postgres:5432/pgpulse \
  app npx tsx scripts/seed.ts
docker compose run --rm --no-deps \
  -v "$PWD/benchmarks:/app/benchmarks" \
  -e PRIMARY_DATABASE_URL=postgres://pgpulse:pgpulse_secret@postgres:5432/pgpulse \
  app npx tsx scripts/benchmark.ts
```

Locally (no Docker, against a reachable primary) the same scripts are
`npm run seed` and `npm run benchmark`. Results land in
[`benchmarks/explain-analyze/`](benchmarks/explain-analyze/).

## Docs

- [`docs/adr/`](docs/adr/) — architecture decision records (pooling, RLS, partitioning, indexes, alerting, replica, diagnostics)
- [`benchmarks/README.md`](benchmarks/README.md) — k6 load test and measured results
- [`docs/SCHEMA.md`](docs/SCHEMA.md) — tables, partitioning, every index, rollups, RLS
- [`docs/SCALING.md`](docs/SCALING.md) — PgBouncer, replica routing, partition maintenance, pg_partman, sub-partitioning, EXPLAIN ANALYZE, alert system
- [`schema/ERD.md`](schema/ERD.md) — Mermaid ERD + partition layout
- [`benchmarks/explain-analyze/`](benchmarks/explain-analyze/) — captured query plans, before/after indexes

## Project layout

```
migrations/           sequential raw SQL (tenants, partitions, indexes, cron, alerts, rollups)
src/db/               PgBouncer-aware pools, lag-aware read router, migration runner
src/rollup/           watermark-cursor rollup worker + segment planner
scripts/              seed.ts (1M events), benchmark.ts (EXPLAIN ANALYZE capture), simulate-load.ts (contention simulator)
src/partitions/       partition lifecycle: daily partitions, DETACH CONCURRENTLY, Parquet -> S3/MinIO, drop
src/ingest/           POST /v1/events[/batch]  (ring buffer -> binary COPY, token buckets)
src/query/            analytics services + rollup-vs-raw routing (range.ts is pure)
src/tenants/          tenant CRUD + key rotation
src/alerts/           rules/events services, routes, evaluator, outbox dispatcher
src/middleware/       api-key auth, per-tenant rate limiting
src/health/           /health (probe) + /internal/db-health (token-gated diagnostics)
src/collectors/       lock-tree collector (pg_blocking_pids + pg_locks) and SQL query normalizer
benchmarks/k6/        k6 load test, 50 concurrent tenants (scripts/k6.sh)
docs/adr/             architecture decision records
docker/               primary (pg_cron image + conf), replica, pgbouncer (MinIO: see docker-compose.yml), demo (sandbox init + seed)
```

## Buffered ingest

`POST /v1/events` and `/v1/events/batch` put events into a bounded in-memory
ring buffer and return `202`. A flush runs when `INGEST_BATCH_SIZE` events are
buffered or every `INGEST_FLUSH_INTERVAL_MS`, whichever comes first. Each flush
opens one transaction per tenant, loads the rows into a temp table with binary
`COPY`, and inserts them into `events`. This runs on a single backend inside one
transaction, so it works through PgBouncer in transaction mode.

- **Idempotency:** send `idempotency_key` on an event (or an `Idempotency-Key`
  header on `/v1/events`). A repeated key for the same tenant is stored once.
  Keys are remembered for 7 days (`ingest_keys`, swept by pg_cron).
- **Backpressure:** each tenant has a token bucket (`INGEST_TENANT_RATE` events/s,
  `INGEST_TENANT_BURST`). A request that exceeds it, or arrives while the buffer
  is at least 85% full, gets `429 Too Many Requests` with a `Retry-After` header.
- **Shutdown:** on SIGTERM the server stops accepting requests and drains the
  buffer before closing the database pools.
- **Durability trade-off:** a `202` means "buffered", not "committed". A hard
  crash (SIGKILL, power loss) loses up to `INGEST_FLUSH_INTERVAL_MS` of events.
  Events whose write fails are retried up to 3 times and then dropped (logged).
