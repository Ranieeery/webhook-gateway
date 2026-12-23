# Webhook gateway

Receives payment webhooks, stores them and delivers them to your services, even when those
services are slow, down or being deployed.

When a provider such as Stripe, Mercado Pago or Asaas reports a payment, your endpoint has
one job: do not lose it and do not process it twice. This gateway takes that job. It answers
the provider only after the event is on disk, then delivers it with retries, keeps the
history of every attempt and lets you replay what failed.

**Status:** portfolio project, tested under load and failure on one machine. It has never
run in production.

## Guarantees

| Guarantee | How |
|---|---|
| An acknowledged event is not lost | `200` is sent only after PostgreSQL commits the event together with its deliveries |
| A repeated webhook is stored once | Unique `(source, provider event ID)` |
| Delivery is at least once | Workers lease deliveries; if one dies, the lease expires and another takes over |
| A slow destination does not stop the others | Each destination may use at most a quarter of the worker slots |

At least once means that a crash between the delivery and its record sends the event again.
Consumers must deduplicate by the `webhook-id` header, which never changes for an event.

For Java services, the [Spring Boot starter](spring-boot-starter) does that: it checks the
signature and records the event in the same transaction as your changes, so each event takes
effect once in your database.

## Try it

Requires Docker.

```sh
docker compose up -d --build --wait
```

Create a source and a destination (`sink` is a fake service included for tests):

```sh
AUTH='Authorization: Bearer development-admin-token'
curl -s -H "$AUTH" localhost:8081/v1/sources -d '{"name": "shop", "provider": "stripe", "secret": "whsec_from_stripe"}'
curl -s -H "$AUTH" localhost:8081/v1/destinations -d '{"source_id": "<source id>", "url": "http://sink:9090/hook"}'
```

Point the provider to `/in/<source id>` on port 8080. The destination response has the secret
that your service uses to verify deliveries, shown only once.

### Before using real secrets

`compose.yaml` comes with an example `MASTER_KEY` and `ADMIN_TOKEN`. Both are public, and the
gateway logs a warning while it uses them. Generate your own before the first start:

```sh
echo "MASTER_KEY=$(openssl rand -base64 32)" >> .env
echo "ADMIN_TOKEN=$(openssl rand -hex 24)" >> .env
```

Git ignores `.env`. Keep a copy of the key: secrets already stored cannot be read with another
one. The rest of `compose.yaml` is also meant for local use: it has a fixed database password
and accepts private destinations.

## How it works

```mermaid
flowchart LR
    P[Provider] -->|signed webhook| I[Ingest :8080]
    I -->|event + deliveries, one commit| DB[(PostgreSQL)]
    I -->|200| P
    DB -->|lease| W[Worker]
    W -->|signed request| D[Your service]
    W -->|result, next retry| DB
    A[Admin API :8081] --> DB
```

One binary runs both roles, or each one alone with `ROLE=api` and `ROLE=worker`.

**Providers.** Every request is authenticated before it is stored.

| `provider` | Authentication | Event ID |
|---|---|---|
| `standard` | [Standard Webhooks](https://www.standardwebhooks.com) HMAC | `webhook-id` |
| `stripe` | `Stripe-Signature` HMAC, 5 minute tolerance | body `id` |
| `mercadopago` | `x-signature` HMAC | signed `data.id` + body `id` |
| `asaas` | `asaas-access-token` shared token | body `id` |

Mercado Pago does not sign the body, only the resource ID. Treat its events as a hint and
read the payment from its API before acting. The formats come from the official documentation
and SDKs. Stripe was also tried with [real test-mode webhooks](#results); Mercado Pago and
Asaas were only tested with generated signatures.

**Retries.** Anything other than a 2xx is retried with exponential backoff and jitter: 5 s,
10 s, 20 s and so on, up to one every 6 hours. By default there are 28 attempts over about
3 days, and `max_attempts` changes it for each destination. `Retry-After` is
respected and `410 Gone` stops at once. When the attempts run out, the delivery is `dead`
and waits for a replay.

**Leases instead of a "processing" status.** Claiming a delivery moves its `next_attempt_at`
to the end of the lease. A crashed worker needs no cleanup: the row is simply due again. The
attempt number works as a fencing token, so a late worker cannot overwrite a newer result.

**Why only PostgreSQL.** The event and its deliveries must commit together. With a separate
broker, that needs an outbox table, which is already most of a queue.

## Results

Ryzen 5 3500 (6 cores), Docker Desktop on Windows 11. PostgreSQL and the gateway had 2 CPUs
each, and k6 ran on the same machine. `fsync` and `synchronous_commit` stayed on. Bodies had
about 1 KB, and the destinations took 5 ms to answer.

| Test | Rate | p50 | p99 | Not sent | Queue at the end |
|---|---|---|---|---|---|
| Average, 30 million/day | 350/s for 30 s | 2 ms | 8 ms | 0 | empty |
| Spike, run 1 | 3,500/s for 30 s | 36 ms | 462 ms | 2,916 (2.4%) | empty |
| Spike, run 2 | 3,500/s for 30 s | 22 ms | 122 ms | 0 | empty |
| Spike, run 3 | 3,500/s for 30 s | 13 ms | 61 ms | 0 | empty |

"Not sent" counts requests k6 could not start on time because earlier ones were still open.
Every request that was sent got a `200`, and every accepted event was delivered. The spread
between the runs shows that 3,500/s is close to the limit of this machine, which also runs
the load generator.

These runs started with an empty database and no monitoring. With Prometheus and Grafana
running on the same machine and about 800,000 events already stored, one spike had a p99 of
445 ms and 7,282 requests not sent (6%).

**Failure test.** While 200 events/s arrived and 10% of the deliveries failed on purpose, the
gateway and then PostgreSQL were killed with `SIGKILL`. Of 5,914 acknowledged events, **none
was lost** and 4 were delivered twice.

**Stripe test.** The Stripe CLI forwarded 18 events from a test account: approved, declined and
refunded payments. All were accepted and delivered, 4 of them after the destination had been
down. An event resent by Stripe was recognized and not delivered again. Requests with an edited
amount, no signature, the signature of another event or a signature older than 5 minutes got
a `401`.

### What it took to reach 3,500 requests/s

The first version saturated at about 2,000 requests/s. Each step came from a measurement:

| Change | What the measurement showed | Spike p99 | Dropped |
|---|---|---|---|
| Baseline | PostgreSQL using all of its 2 CPUs, one transaction per event | 1,010 ms | 36,299 |
| Batch concurrent writes | Batches only form while the writers are busy, so light load gains no delay | 63 ms | 316 |
| Turn JIT off | `EXPLAIN ANALYZE`: 30 ms compiling a claim query that runs in 2 ms | 208 ms | 57 |
| 512 worker slots | Workers idle, waiting for commits. The queue drained 1.8x faster, but the spike got worse | 1,000 ms | 29,175 |
| Match idle connections to the slots | CPU profile: 66% of the time opening connections | 74 ms | 0 |

These are single runs, and results vary between runs. The JIT change made ingest slower
because delivery stopped starving and began to compete for the same CPUs.

## Reproduce

```sh
# profiles: average (350/s), spike (3,500/s) and limit
docker compose run --rm k6 run -e PROFILE=spike /load/webhooks.js

# kills the gateway and PostgreSQL while sending events, then compares both sides
# (with your own token: go run ./cmd/crashtest -token <ADMIN_TOKEN>)
go run ./cmd/crashtest

# integration tests start their own PostgreSQL
go test ./...

# the starter, including a test against the real gateway
cd spring-boot-starter && mvn verify
```

## Dashboard

```sh
docker compose --profile monitoring up -d --build --wait
```

Open <http://localhost:3030>. The data source, the dashboard and the alerts are loaded from
[`monitoring/`](monitoring), with nothing to configure by hand. After editing those files, run
`docker compose restart grafana`.

| Alert | Fires when |
|---|---|
| Destination not receiving events | Its oldest event has waited for more than 2 minutes, for 1 minute |
| Deliveries gave up | Some delivery ran out of attempts in the last hour |
| Gateway is down | Prometheus cannot reach it for 30 seconds |

The first one looks at the waiting time instead of the failure rate. Retries end up hours
apart, so a failure rate would drop to zero while the destination is still down.

To be notified on Discord, put `DISCORD_WEBHOOK_URL=<your webhook>` in a `.env` file. Without
it, notifications go to the log of the fake destination: `docker compose logs sink`.

![Dashboard during six minutes of uneven traffic, with a slow, a failing and an unavailable destination](docs/dashboard.png)

The picture shows six minutes of uneven traffic, up to 2,200 requests/s, with three troubled
destinations. `demo-down` was offline for 4 minutes: the dashed lines mark its alert becoming
pending, firing and resolving by itself after it came back. `demo-slow` was too slow for its
load and built a queue of about 1,500 deliveries, while the main one kept receiving events as
they arrived. `demo-flaky` failed half of its requests and allowed only 3 attempts, hence the
deliveries that gave up. The measurements in [Results](#results) were taken without the monitoring stack.

## Admin API

All `/v1` routes need `Authorization: Bearer <ADMIN_TOKEN>`. Keep port 8081 private.

| Route | Purpose |
|---|---|
| `POST /v1/sources`, `GET /v1/sources` | Create and list sources |
| `POST /v1/destinations`, `GET /v1/destinations` | Create and list destinations |
| `PATCH /v1/destinations/{id}` | Pause or resume, with `{"enabled": false}` |
| `GET /v1/events?status=dead` | Search by `status` and `source_id`; paginate with `before` and `limit` |
| `GET /v1/events/{id}` | Body (base64), deliveries and every attempt |
| `POST /v1/deliveries/{id}/replay` | Send one delivery again |
| `POST /v1/destinations/{id}/replay-dead` | Send every dead delivery again |
| `GET /metrics`, `/healthz`, `/readyz` | Prometheus metrics and probes, no token |

## Configuration

| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL 18 or newer |
| `MASTER_KEY` | required | 32 bytes in base64, encrypts the stored secrets (`openssl rand -base64 32`) |
| `ADMIN_TOKEN` | required | At least 16 characters |
| `ROLE` | `all` | `all`, `api` or `worker` |
| `WORKER_CONCURRENCY` | `512` | Requests in flight per process |
| `RETRY_BASE`, `RETRY_MAX` | `5s`, `6h` | Backoff limits |
| `LEASE` | `45s` | How long a crashed worker holds a delivery |
| `ALLOW_PRIVATE_DESTINATIONS` | `false` | Private addresses are refused to prevent SSRF |

The remaining ones are in [`config.go`](internal/config/config.go).

## Known limits

- Payloads are stored in plain text and never expire. Payment events hold personal data, so
  real use needs retention and encryption of the bodies.
- `max_concurrency` applies per worker process, not across all of them.
- Order is not guaranteed.
- The master key cannot be rotated yet.
- Four or more slow destinations together can still fill a worker.

## License

[MIT](LICENSE)
