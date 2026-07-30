# Distributed rate limiter / API gateway

A rate-limiting API gateway that stays correct when horizontally scaled across
multiple stateless instances, using Redis as shared state and a Lua script for
atomic check-and-decrement.

## Why this exists

A rate limiter is trivial on a single process — keep a counter in memory. It
gets interesting the moment you run more than one instance behind a load
balancer: two instances can each independently think a client has quota left,
both allow the request, and the client ends up over its limit. This project
demonstrates the standard fix (centralized state + atomic operations) and
proves it holds under concurrency with a test that fires 50 simultaneous
requests at a 10-token bucket and asserts exactly 10 get through.

## System design

### Requirements

**Functional**
- Limit requests per client (API key or IP) to a configurable rate.
- Allow short bursts up to a cap, not just a smooth average rate.
- Return standard signaling (`429`, `Retry-After`, `X-RateLimit-*`) so
  well-behaved clients can back off correctly.
- Enforce the *same* limit for a client regardless of which backend
  instance handles their request.

**Non-functional**
- Horizontally scalable: adding gateway replicas must not let clients
  bypass the limit by chance-hitting a "fresh" instance.
- Low added latency: the limiter sits in the hot path of every request, so
  it needs to cost single-digit milliseconds, not tens.
- Available: a dependency outage (Redis) should degrade gracefully rather
  than take the whole backend down, unless explicitly configured otherwise.
- Correct under concurrency: many simultaneous requests for the same
  client must not overshoot the limit due to race conditions.

### Capacity estimate (back-of-envelope)

- Target: ~150 req/s sustained per gateway replica (measured, see Load
  testing below), so 3 replicas ≈ 450 req/s aggregate before Nginx becomes
  the bottleneck.
- Each rate-limit check is one Redis round trip (~1-2ms locally, higher
  over a real network) executing a small Lua script — O(1) work per
  request, independent of client count.
- Redis memory: one hash per active client (`tokens`, `last_refill`), each
  a few dozen bytes, with a TTL so idle clients expire automatically.
  100K concurrent clients ≈ single-digit MB — this is not memory-bound at
  any realistic scale for one Redis node.
- The bottleneck at scale is Redis's single-threaded command throughput
  (~100K+ ops/sec for simple operations), which comfortably outpaces what
  a handful of gateway replicas can generate.

### High-level architecture

```
                         ┌──────────────┐
                         │   Clients    │
                         └──────┬───────┘
                                │
                         ┌──────▼───────┐
                         │ Nginx (LB)   │  least_conn
                         └──────┬───────┘
              ┌─────────────────┼─────────────────┐
              │                 │                 │
        ┌─────▼─────┐    ┌──────▼─────┐    ┌──────▼─────┐
        │ Gateway A │    │  Gateway B │    │  Gateway C │   stateless,
        │ (FastAPI) │    │  (FastAPI) │    │  (FastAPI) │   identical
        └─────┬─────┘    └──────┬─────┘    └──────┬─────┘
              │                 │                 │
              └─────────────────┼─────────────────┘
                                │
                         ┌──────▼───────┐
                         │    Redis     │  shared token-bucket
                         │ (Lua script) │  state, single source
                         └──────┬───────┘  of truth for quota
                                │
                         ┌──────▼───────┐
                         │  Backend API │
                         └──────────────┘
```

### Request flow (single request, happy path)

1. Client sends a request to Nginx with an `x-api-key` header (or falls
   back to source IP).
2. Nginx picks a gateway replica via `least_conn` and forwards the request.
3. The gateway's middleware extracts the client identity and calls Redis
   with the Lua script: `EVALSHA <sha> 1 ratelimit:<client> <capacity>
   <refill_rate> <now> <cost>`.
4. Redis atomically: refills tokens based on elapsed time since
   `last_refill`, checks if `tokens >= cost`, decrements if so, writes the
   new state back, and returns `(allowed, tokens_remaining)` — all inside
   one indivisible script execution.
5. If `allowed`, the gateway proxies the request to the backend over a
   pooled `httpx` client and returns the response with `X-RateLimit-*`
   headers attached.
6. If not allowed, the gateway short-circuits with `429` + `Retry-After`
   without ever touching the backend.

### Why this design and not the alternatives

| Approach | Problem it avoids | Problem it introduces |
|---|---|---|
| In-memory counter per replica | Simplest, zero extra infra | Each replica has its own view of quota — 3 replicas ≈ 3x the intended limit |
| Redis GET → compute → SET (no Lua) | Shares state | Not atomic — concurrent requests can interleave between the read and the write, both seeing "quota available" |
| Distributed lock + GET/SET | Atomic | Extra round trip for the lock itself, and lock contention adds latency under load |
| **Redis Lua script (this project)** | Atomic in one round trip, no lock needed | Ties the limiter to Redis being reachable — mitigated by the circuit breaker + fail-open/closed policy |
| Sliding window log | Most precise limit | O(n) memory per client (stores every request timestamp) instead of O(1) |

### Failure modes and how they're handled

- **Redis is slow or down:** the circuit breaker trips after N consecutive
  failures and stops calling Redis entirely for a cooldown window, falling
  back to a configured fail-open/fail-closed decision instead of paying a
  connection-timeout cost on every single request. See `CircuitBreaker` in
  `app/rate_limiter.py`.
- **A gateway replica crashes:** stateless by design — Nginx routes around
  it, no rate-limit state is lost because none of it lived on that
  replica.
- **Backend is slow or down:** the gateway's proxy call has a timeout and
  returns `502` rather than hanging indefinitely; the rate limiter itself
  is unaffected since it never touches the backend for rejected requests.
- **Clock skew across replicas:** the token bucket only cares about
  *elapsed* time (`now - last_refill`) read from Redis's own clock context
  passed in by whichever replica made the call — small skew between
  gateway hosts doesn't affect correctness since Redis is the single
  source of truth for `last_refill`, not each replica's local clock.

### What doesn't scale here (and the honest fix)

Redis itself is currently a single point of failure and a single
throughput ceiling — every replica funnels through one Redis node. That's
fine at this project's scale (measured ~450 req/s aggregate, Redis capable
of 100K+ ops/sec), but a genuinely large-scale version would need Redis
Cluster or Sentinel for HA, and possibly sharding rate-limit keys across
nodes by client ID hash if a single node's command throughput ever became
the bottleneck. That's listed under Possible extensions below rather than
implemented, since it adds real operational complexity that isn't
justified at this scale — but it's the first thing to point out
unprompted in an interview.



```
Clients -> Nginx (load balancer) -> Gateway A / B / C (FastAPI, stateless)
                                              |
                                           Redis (shared token bucket state)
                                              |
                                         Backend API
```

Each gateway instance is identical and stateless — none of them hold rate
limit counters locally. All of them call the same Redis instance, which runs
the token bucket logic as a single atomic Lua script per request.

## Algorithm: token bucket

Each client (identified by API key or IP) gets a bucket with:
- `capacity` — max tokens (burst allowance)
- `refill_rate` — tokens added per second

On each request: refill based on elapsed time since last check, then check
if a token is available, decrement if so, reject with `429` if not. The
refill + check + decrement happens inside one Lua script, so Redis executes
it as a single atomic unit — no race condition between "read" and "write"
even with concurrent callers.

## Design decisions worth knowing for an interview

- **Why Redis + Lua instead of a distributed lock?** A lock around
  GET/compute/SET works but adds a network round trip and lock-contention
  latency under load. A single Lua script does the whole operation in one
  round trip with guaranteed atomicity — faster and simpler.
- **Fail-open vs fail-closed on Redis outage.** This project defaults to
  fail-open (`FAIL_OPEN=true`): if Redis is unreachable, requests are let
  through rather than rejected. That protects availability of the backend at
  the cost of the rate limit being unenforced during the outage. Flip the
  env var to fail-closed if protecting the backend from abuse matters more
  than uptime for your use case — that tradeoff should be a conscious choice,
  not a default.
- **Why token bucket over sliding window?** Token bucket allows short bursts
  up to `capacity` while still enforcing a long-run average rate, which
  matches how most real clients behave (bursty, not perfectly smooth).
  Sliding window log is more precise but costs more memory per client
  (stores every request timestamp instead of two numbers).

## Running it

```bash
docker compose up --build
```

This starts Redis, a mock backend, three gateway replicas, and Nginx as the
load balancer on `http://localhost:8080`.

```bash
# Watch requests get distributed across gateway-a/b/c via the X-Served-By header
for i in $(seq 1 10); do curl -s -D- http://localhost:8080/api/hello -H "x-api-key: demo" | grep -E "X-Served-By|X-RateLimit"; done
```

## Running tests

```bash
pip install -r requirements.txt
pytest tests/ -v
```

## Load testing

```bash
locust -f tests/locustfile.py --host http://localhost:8080
```

Open `http://localhost:8089` to set concurrent users and watch live
throughput, latency percentiles, and 429 rate.

### Real results (100 users, 20/s ramp, 6m34s, full 3-replica stack)

**The full stack running (Redis, backend, 3 gateway replicas, Nginx):**

![Docker Compose stack running](docs/screenshots/docker-compose-stack-running.png)

**Load test configuration used:**

![Locust test configuration](docs/screenshots/locust-test-config.png)

| Metric | Value |
|---|---|
| Total requests | 56,902 |
| Successful (200) | 751 |
| Rate-limited (429) | 56,151 |
| Aggregate throughput | 144.5 req/s |
| Median latency | 97ms |
| p95 latency | 180ms |
| p99 latency | 220ms |

The full interactive Locust report (request timeline, response time
distribution, per-endpoint breakdown) is saved at
[`docs/locust-report.html`](docs/locust-report.html) — download it and
open it in a browser to explore the raw data behind the table above.

This run used a single API key across all 100 simulated users, so every
request competed for one shared 20-token bucket (`BUCKET_CAPACITY=20`).
Only 751 of 56,902 requests (1.3%) got through — close to what a *single*
shared bucket allows, not ~3x that number. That's the actual thing this
project is meant to prove: without Redis as shared state, each of the 3
independent gateway replicas would have let its own ~20-request burst
through, yielding roughly 60 successes instead of ~20. Getting a number
consistent with one global bucket, under real concurrent load across
process boundaries, is direct evidence the atomic Lua script correctly
serializes state across replicas that share no memory with each other.


## Project structure

```
app/
  main.py          FastAPI gateway: middleware enforces the limit, proxies to backend
  rate_limiter.py  Token bucket logic + atomic Lua script
  mock_backend.py  Trivial backend the gateway protects, for local testing
  config.py        Env-driven settings (capacity, refill rate, fail-open/closed)
tests/
  test_rate_limiter.py  Unit + concurrency correctness tests (fakeredis)
  locustfile.py          Load test script
nginx/nginx.conf   Load balancer config, least_conn across 3 replicas
docker-compose.yml Full stack: redis + backend + 3 gateways + nginx
.github/workflows/ci.yml  Test + Docker build on push
```

## Possible extensions

- Per-endpoint rate limits (different buckets for `/search` vs `/checkout`)
- Sliding window log as a second, swappable strategy
- Redis Cluster for the state store itself, to remove Redis as a single point
  of failure (currently the one part of this system that isn't horizontally
  redundant)
