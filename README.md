# Webhook Relay

[![CI](https://github.com/aamfahrur/webhook-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/aamfahrur/webhook-relay/actions/workflows/ci.yml)

A small Go service that receives webhooks, commits them to PostgreSQL, then
forwards them to your application. The sender gets its `202` as soon as the
event is stored. If your application is down, the relay retries for a while, then
keeps the event so you can replay it.

```mermaid
flowchart LR
    S[Webhook sender] -->|POST /in/id| A[HTTP API]
    A -->|INSERT| P[(PostgreSQL)]
    W[Worker pool] -->|claim, record result| P
    W -->|POST| T[Your application]
```

## Quick start

Requires Docker. The stack includes a demo receiver that logs what it gets.

```sh
git clone https://github.com/aamfahrur/webhook-relay.git
cd webhook-relay
docker compose up -d --build

# Register a destination. The response contains an ingest_path.
curl localhost:8080/v1/endpoints \
  -H "Authorization: Bearer dev-token" \
  -d '{"name":"demo","target_url":"http://receiver:9000/hook"}'

# Send a webhook to that path.
curl localhost:8080/in/ep_REPLACE_ME -d '{"order":42}'

# See it arrive, and check its delivery status.
docker compose logs receiver
curl localhost:8080/v1/events -H "Authorization: Bearer dev-token"
```

### Try an outage

```sh
docker compose stop receiver
curl localhost:8080/in/ep_REPLACE_ME -d '{"order":43}'   # still accepted
curl localhost:8080/v1/events -H "Authorization: Bearer dev-token"   # pending, with last_error
docker compose start receiver
docker compose logs -f receiver   # arrives on the next retry
```

In Windows PowerShell, run these in Git Bash, or use `curl.exe` and adjust the quoting.

## Dashboard

Open <http://localhost:8080> and enter the admin token (`dev-token` locally) to
watch events, add endpoints and replay failures. The page is plain HTML and
JavaScript embedded in the binary, so there is no frontend build.

## When retries run out

After `MAX_ATTEMPTS` failures an event is marked `failed` and kept. Those events
are the dead-letter queue. Fix the target, then replay them from the dashboard or
the API:

```sh
AUTH="Authorization: Bearer dev-token"
curl "localhost:8080/v1/events?status=failed" -H "$AUTH"
curl -X POST localhost:8080/v1/events/evt_REPLACE_ME/replay -H "$AUTH"             # one event
curl -X POST localhost:8080/v1/endpoints/ep_REPLACE_ME/replay-failed -H "$AUTH"    # all of them
```

The full API is described in [api/openapi.yaml](api/openapi.yaml).

## Metrics

Prometheus metrics are served on a separate port, `:9090`, so they stay private
when the main port is public.

| Metric | Type | Meaning |
|---|---|---|
| `relay_events_received_total` | counter | Webhooks accepted and stored |
| `relay_delivery_attempts_total{result}` | counter | Attempts that were `delivered`, will `retry`, or `failed` for good |
| `relay_delivery_duration_seconds` | histogram | Time per attempt |
| `relay_queue_events{status}` | gauge | Events `pending`, `delivering` or `failed` |

To try it with a local Prometheus on <http://localhost:9091>:

```sh
docker compose --profile monitoring up -d
```

## Design

- **PostgreSQL is the queue.** Workers claim events with
  `FOR UPDATE SKIP LOCKED`, so they never block each other or take the same
  event, and there is no separate broker to run.
- **Crashes do not lose events.** A claim is a lease. If a worker dies, the
  event becomes claimable again when the lease runs out. Results are matched on
  the attempt number, so a worker that overran its lease cannot overwrite a
  newer result.
- **Retries back off exponentially with jitter.** The delay doubles after each
  failure, up to a cap, and up to half of it is removed at random so events that
  failed together do not return as one spike. Any response other than 2xx counts
  as a failure. With the defaults, retries span between 1.2 and 2.4 hours.
- **Order is not guaranteed.** A retried event can arrive after newer ones.
- **Delivery is at least once.** A crash between sending and recording the
  result causes a second send. Each request carries `X-Relay-Event-Id` so the
  receiver can deduplicate. A replay keeps the same ID.
- **Payloads are forwarded byte for byte,** with their original headers, so
  signatures such as `X-Hub-Signature-256` still verify.
- **Shutdown is graceful.** On SIGTERM the service stops taking work and lets
  deliveries in flight finish.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL connection string |
| `ADMIN_TOKEN` | required | Bearer token for `/v1/*` |
| `ADDR` | `:8080` | Listen address |
| `METRICS_ADDR` | `:9090` | Listen address for metrics |
| `WORKERS` | `8` | Concurrent deliveries |
| `DELIVERY_TIMEOUT` | `10s` | Time limit for one delivery |
| `MAX_ATTEMPTS` | `12` | Attempts before an event is marked `failed` |
| `RETRY_BASE_DELAY` | `5s` | Delay before the first retry |
| `RETRY_MAX_DELAY` | `1h` | Longest delay between retries |

Docker Compose uses `dev-token` unless `ADMIN_TOKEN` is set. Change it before
exposing the service. Anyone with the admin token can make the relay send
requests to any address it can reach, including internal ones.

## Tests

```sh
docker compose up -d --wait db
TEST_DATABASE_URL=postgres://relay:relay@127.0.0.1:5433/relay go test ./...
```

Without `TEST_DATABASE_URL`, tests that need PostgreSQL are skipped.

GitHub Actions runs these with the race detector, plus `go vet`, staticcheck,
govulncheck and an image build. See [ci.yml](.github/workflows/ci.yml).

## Not included

- Per-endpoint retry settings and rate limits
- Verifying sender signatures: they are passed on for your application to check
- Deleting old events: the table grows until you prune it
