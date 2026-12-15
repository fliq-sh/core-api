# Fliq

[![CI](https://github.com/fliq-sh/core-api/actions/workflows/ci.yml/badge.svg)](https://github.com/fliq-sh/core-api/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/fliq-sh/core-api?sort=semver)](https://github.com/fliq-sh/core-api/releases)
[![Go Report Card](https://goreportcard.com/badge/github.com/fliq-sh/core-api)](https://goreportcard.com/report/github.com/fliq-sh/core-api)

**Outbound HTTP you can't afford to drop — buffers, jobs, and cron on just Postgres.**

Fliq delivers HTTP calls for you, reliably. Push items into a **buffer** and Fliq
delivers them to your target **in order**, at a **rate limit you set**
(per-second token bucket), backing off when the target returns `429` and
honoring its `Retry-After`. Schedule one-off **jobs** for an exact time, or
recurring **cron** schedules. Every delivery retries with backoff; jobs keep a
full per-attempt history, buffer items their retry count and latest outcome. It runs on **just Postgres: no Redis, no Kafka, no
broker**. Two small Go binaries, one database.

Don't want to run it? **[fliq.sh](https://fliq.sh)** hosts it with a free tier of
**100,000 executions/day, no card required**.

---

## Self-host in 60 seconds

Only Docker is required. No Clerk account, no Redis, no external services.

```bash
git clone https://github.com/fliq-sh/core-api.git && cd core-api

# Your own HS256 signing secret (min 32 chars). Ports bind to 127.0.0.1 only.
export JWT_SECRET="$(openssl rand -hex 32)"

# Starts Postgres, runs migrations, then brings up the API + scheduler.
docker compose --profile migrate --profile app up --build -d

curl localhost:8080/health
# {"status":"ok","time":"...","version":"dev"}
```

Get an API token. Self-hosted Fliq authenticates with HS256 JWTs signed by
the `JWT_SECRET` you exported above.
Mint one for any user id; the first authenticated request provisions that user.

```bash
SECRET="$JWT_SECRET"   # must match the server's JWT_SECRET
b64() { openssl base64 -A | tr '+/' '-_' | tr -d '='; }
h=$(printf '{"alg":"HS256","typ":"JWT"}' | b64)
p=$(printf '{"sub":"local-user","exp":%d}' "$(($(date +%s)+31536000))" | b64)
s=$(printf '%s.%s' "$h" "$p" | openssl dgst -sha256 -hmac "$SECRET" -binary | b64)
JWT="$h.$p.$s"

# Exchange the JWT for a long-lived API token (fliq_sk_*):
curl -s -X POST localhost:8080/tokens \
  -H "Authorization: Bearer $JWT" -H 'Content-Type: application/json' \
  -d '{"name":"self-host"}'
# → {"token":"fliq_sk_...", ...}
export FLIQ_TOKEN=fliq_sk_...
```

### Try it

```bash
# A rate-limited, strictly ordered buffer: a sustained 5 deliveries/sec (bucket capacity 5).
curl -s -X POST localhost:8080/buffers \
  -H "Authorization: Bearer $FLIQ_TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"orders","url":"https://httpbin.org/post","rate_limit":5}'
# → {"id":"<buffer-id>", ...}

# Push items; they are delivered in submission order.
curl -s -X POST localhost:8080/buffers/<buffer-id>/items \
  -H "Authorization: Bearer $FLIQ_TOKEN" -H 'Content-Type: application/json' \
  -d '{"body":"{\"order\":1}"}'

# A one-off job at an exact time.
curl -s -X POST localhost:8080/jobs \
  -H "Authorization: Bearer $FLIQ_TOKEN" -H 'Content-Type: application/json' \
  -d '{"url":"https://httpbin.org/post","method":"POST","scheduled_at":"2030-01-01T00:00:00Z"}'

# A recurring cron schedule (standard 5-field cron, UTC).
curl -s -X POST localhost:8080/schedules \
  -H "Authorization: Bearer $FLIQ_TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"nightly","cron_expr":"0 3 * * *","url":"https://httpbin.org/post"}'
```

Inspect results with `GET /jobs/:id/attempts` and `GET /buffers/:id/items`.
Stop everything with `docker compose --profile app down`.

Prebuilt `server` / `scheduler` binaries for Linux and macOS (amd64/arm64) are
attached to each [release](https://github.com/fliq-sh/core-api/releases), and
images are published to `ghcr.io/fliq-sh/core-api/{server,scheduler,migrate}`.

---

## How it works

- **Claiming with `FOR UPDATE SKIP LOCKED`.** Workers claim due work with one
  atomic SQL statement; each gets a disjoint set of rows. No broker, no
  coordinator, no duplicate claims.
- **Heartbeat + reaper for crash recovery.** A running job heartbeats every 10s.
  The reaper resets anything whose heartbeat went stale (worker crashed, pod
  killed) back to `pending`, or to `failed` once retries are exhausted.
  In-flight executions are fenced when their lease is lost.
- **Strict per-buffer ordering** (with the supported single scheduler replica).
  One item per buffer in flight; item N+1 is sent
  only after item N is terminal. Retries hold the line; a poison item that
  exhausts retries is marked `failed` and the buffer moves on.
  ([design](docs/design/buffer-delivery.md))
- **DB-coordinated token bucket.** `rate_limit` is a true per-second rate,
  persisted in Postgres so it stays correct across replicas. A `429` from the
  target reschedules the item for its `Retry-After` (60s if absent). A `429`
  never fails an item and holds the buffer until the target accepts it, but it
  does increment the item's `retry_count`, so it eats into the budget for later
  non-429 failures.
- **At-least-once, with dedupe.** Scheduled job executions, buffer deliveries
  and completion webhooks carry a stable `X-Fliq-Delivery-Id` header so your endpoint can drop duplicates. Requests can
  be HMAC-signed; idempotency keys are supported on create.
- **Failure alerts + dead-letter replay.** Slack, email, or webhook alerts on
  permanent failure; replay any failed job or buffer item.

```
[ Client ]
    │  REST API
    ▼
[ server ]  ──────────────────────────────────┐
    │                                         │
    ▼                                         ▼
[ PostgreSQL ] ◄──────────────── [ scheduler ]
                                  Worker + Reaper + Dispatcher + Drainer + Executor
```

More in [`docs/design`](docs/design).

---

## Configuration

Everything is env-driven (`caarlos0/env`); the compose file sets sane local defaults.
The ones that matter when self-hosting:

| Var | Purpose |
|---|---|
| `DATABASE_URL` | Postgres connection string |
| `JWT_SECRET` | HS256 signing secret for local auth (min 32 chars) — **change it** |
| `CLERK_JWKS_URL` | set only to use Clerk RS256 auth instead of the HS256 path |
| `WORKER_COUNT` / `POLL_INTERVAL_SEC` | scheduler concurrency + poll cadence |
| `DRAINER_CONCURRENCY` | how many buffers drain in parallel |
| `STRIPE_*` | optional — only needed for paid top-ups |
| `RESEND_API_KEY` | optional — enables email alerts |

To run the binaries directly instead of in Docker, see **Local dev** below.

---

## Hosted: fliq.sh

| Plan | Executions | Price |
|---|---|---|
| Free | 100,000 / day | $0, no card |
| Pay-as-you-go | Unlimited | $1 per 100,000 executions |

No seat fees. No contracts. Same code as this repo.

---

## What's built

| Area | Status |
|---|---|
| One-off job scheduling — create, claim, execute, retry | ✅ Done |
| Cron schedules — recurring jobs with pause/resume | ✅ Done |
| Buffers — ordered, rate-limited delivery honoring `Retry-After` | ✅ Done |
| At-least-once execution (FOR UPDATE SKIP LOCKED + reaper) | ✅ Done |
| Crash recovery (heartbeat + reaper process) | ✅ Done |
| Durable, retrying completion webhooks (outbox) | ✅ Done |
| API token auth (`fliq_sk_*`) + Clerk JWT | ✅ Done |
| Per-user job isolation (ownership enforced at query level) | ✅ Done |
| Credit system — free tier + pay-as-you-go via Stripe | ✅ Done |
| Failure alerts — Slack/email/webhook on retry exhaustion | ✅ Done |
| Usage & failure analytics — per-account stats + per-buffer breakdown | ✅ Done |
| Dead-letter replay — re-run a failed job or buffer item | ✅ Done |
| CI pipeline (lint, tests, migrations against real Postgres) | ✅ Done |

---

## Stack

| Concern | Choice |
|---|---|
| Language | Go 1.26 |
| Web framework | Gin |
| Database | PostgreSQL via `pgx/v5` |
| Migrations | goose |
| Auth | Clerk (JWT RS256 via JWKS) + API tokens (HS256 fallback for self-host/local dev) |
| Billing | Stripe — webhooks + credit system |
| Config | `caarlos0/env` — struct tags, no `.env` files in Go code |
| Linter | golangci-lint v2 |

---

## Local dev

```bash
# Prerequisites: Docker, direnv, goose
eval "$(direnv hook zsh)"   # if not already in ~/.zshrc

docker compose up -d postgres
cp .envrc.example .envrc    # set JWT_SECRET (openssl rand -hex 32); drop CLERK_JWKS_URL for HS256 auth
direnv allow
goose -dir ./migrations postgres "$DATABASE_URL" up

go run ./cmd/server        # terminal 1
go run ./cmd/scheduler     # terminal 2

make test                  # unit tests
make test-int              # integration tests (needs Postgres)
```

See `CLAUDE.md` for the full local setup guide and coding conventions.

---

## Releases

Push a SemVer tag (`v1.2.3` or `v1.2.3-rc.1`; anything else is rejected) to cut a release: CI runs, then `make dist` builds the binaries
+ `checksums.txt` into a GitHub Release with generated notes, and multi-arch
images are pushed to `ghcr.io/fliq-sh/core-api/*`. Build the same archives
locally with `make dist VERSION=v0.1.0`.
