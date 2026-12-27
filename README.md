# Distributed Rate-Limiting API Gateway

> A token-bucket API gateway that enforces one shared quota per client across horizontally scaled, stateless replicas, using an atomic Redis Lua script.

[![CI](https://github.com/Paarth01/rate-limiter/actions/workflows/ci.yml/badge.svg)](https://github.com/Paarth01/rate-limiter/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-0ea5e9)
![Redis](https://img.shields.io/badge/redis-7%20%2B%20Lua-0ea5e9)
![License](https://img.shields.io/badge/license-MIT-0ea5e9)

![Docker Compose stack running](docs/screenshots/docker-compose-stack-running.png)

## Problem

A rate limiter on one process is just a counter in memory. Behind a load balancer it breaks: each replica keeps its own count, so a client spread across three replicas gets roughly three times its quota. A naive shared-state fix (`GET` → compute → `SET` in Redis) also fails under concurrency, because two replicas can both read "1 token left" before either writes.

## Solution

Every gateway replica is stateless and delegates the decision to Redis. The whole refill → check → decrement step runs as **one Lua script**, which Redis executes atomically. No other command can interleave, so the quota holds no matter how many replicas call it at once. A circuit breaker and an explicit fail-open/fail-closed policy decide what happens when Redis itself is unavailable.

## Key features

- **Atomic token bucket in Lua:** refill, check and decrement in a single round trip, timed by Redis's own clock so every replica agrees, with a TTL so idle clients expire ([`app/rate_limiter.py`](app/rate_limiter.py)).
- **Shared quota across replicas:** three FastAPI gateways behind Nginx (`least_conn`) hold no quota state of their own. CI starts two gateway containers against one Redis and checks they enforce a single quota.
- **Graceful degradation:** a closed/open/half-open circuit breaker stops calling Redis after repeated failures and sends a single probe when the cooldown ends. `FAIL_OPEN` then chooses availability (let traffic through) or protection (reject).
- **Standard client signalling:** `429` with `Retry-After`, `X-RateLimit-Limit`, `X-RateLimit-Remaining`, plus `X-Served-By` to show which replica answered.
- **Client identity that can't be gamed:** only allowlisted API keys (`API_KEYS`) get their own bucket; anything else is limited by the real client IP, which Nginx passes in a header clients can't spoof.
- **Pooled upstream proxy:** surviving requests are forwarded to the backend over one reused `httpx.AsyncClient`, with the backend's status, body and headers. The gateway returns `502` if the backend is unreachable.
- **Tests + CI:** 23 unit tests (limiter, resilience, client identity, proxy) and 2 integration tests against two running gateways run on every push to `main` and every pull request, along with a Docker image build.

## Tech stack

| Layer | Tech |
|---|---|
| Gateway | Python 3.12, FastAPI, uvicorn, httpx |
| Shared state | Redis 7, Lua script via `redis.asyncio` `register_script` (EVALSHA) |
| Load balancing | Nginx 1.27 (`least_conn`) |
| Infra | Docker, Docker Compose |
| Testing | pytest, pytest-asyncio, fakeredis (with Lua), Locust |
| CI | GitHub Actions |

## Architecture

```mermaid
flowchart LR
    C[Clients] --> N[Nginx<br/>least_conn]
    N --> A[Gateway A]
    N --> B[Gateway B]
    N --> G[Gateway C]
    A & B & G -- "EVALSHA token_bucket.lua" --> R[(Redis<br/>one hash per client)]
    A & B & G -- "allowed → proxy" --> API[Backend API]
```

### Request flow

```mermaid
sequenceDiagram
    participant Client
    participant GW as Gateway replica
    participant Redis
    participant API as Backend
    Client->>GW: GET /api/hello (x-api-key)
    GW->>Redis: EVALSHA bucket(key, capacity, rate, now, cost)
    Note over Redis: refill → check → decrement<br/>atomically in one script
    Redis-->>GW: {allowed, tokens_left}
    alt allowed
        GW->>API: proxy request (pooled httpx)
        API-->>GW: 200
        GW-->>Client: 200 + X-RateLimit-* headers
    else empty bucket
        GW-->>Client: 429 + Retry-After
    end
```

## Getting started

### Prerequisites
Docker with Docker Compose. Python 3.12 is only needed to run the tests locally.

### Run the full stack

```bash
git clone https://github.com/Paarth01/rate-limiter.git
cd rate-limiter
docker compose up --build
```

This starts Redis, a mock backend, three gateway replicas and Nginx on `http://localhost:8080`.

### Configuration

All settings are environment variables ([`app/config.py`](app/config.py)):

| Variable | Default | Meaning |
|---|---|---|
| `BUCKET_CAPACITY` | `20` | Burst size (max tokens) |
| `REFILL_RATE_PER_SEC` | `5` | Long-run allowed rate |
| `FAIL_OPEN` | `true` | Allow traffic when Redis is unavailable |
| `CIRCUIT_FAILURE_THRESHOLD` | `3` | Consecutive Redis failures before the circuit opens |
| `CIRCUIT_OPEN_SECONDS` | `5` | How long the circuit stays open before a single probe retries Redis |
| `API_KEYS` | empty | Comma-separated keys that get their own bucket; other requests are limited by client IP. Compose sets `demo,load-test-client` |
| `FORWARDED_ALLOW_IPS` | `127.0.0.1` | Read by uvicorn: peers whose `X-Forwarded-For` is trusted. Compose sets `*` because gateways are only reachable through Nginx, which overwrites the header |

## Usage

```bash
# Requests are spread across replicas, but they all draw from one shared bucket
for i in $(seq 1 25); do
  curl -s -o /dev/null -D - http://localhost:8080/api/hello -H "x-api-key: demo" \
    | grep -E "HTTP/|X-Served-By|X-RateLimit-Remaining"
done
```

The first ~20 requests return `200` with a falling `X-RateLimit-Remaining`, whichever replica serves them. After that you get `429` until tokens refill at 5 per second.

## Testing

```bash
pip install -r requirements.txt
pytest tests/ -v          # 23 unit tests; the 2 integration tests skip unless GATEWAY_URLS is set
```

| Test file | What it covers |
|---|---|
| `tests/test_rate_limiter.py` | Capacity, empty bucket, refill over time, 50 concurrent requests against a 10-token bucket (exactly 10 allowed), refill unaffected by a skewed gateway clock, per-client isolation |
| `tests/test_resilience.py` | Circuit-breaker state transitions including a single half-open probe and probe expiry, fail-open vs fail-closed fallback |
| `tests/test_identity.py` | API-key allowlist with IP fallback; the Nginx/Compose settings that make client IPs trustworthy |
| `tests/test_proxy.py` | Upstream status, body and headers (including repeated `Set-Cookie`) reach the client |

The unit tests use `fakeredis`, which runs the Lua script in-process: they prove the script logic, not that separate processes share one bucket. `tests/integration/test_shared_quota.py` checks that against real gateways and one Redis, and CI runs it in the `shared-quota` job. The job starts Redis, the backend and `gateway-a`/`gateway-b` with [`docker-compose.ci.yml`](docker-compose.ci.yml), which publishes each gateway and sets a 10-token bucket that doesn't refill during the test. Then:

- **Sequential:** 30 requests alternate between the two gateways. Exactly 10 succeed, and `X-RateLimit-Remaining` counts 9, 8, …, 0 whichever gateway answers.
- **Concurrent:** 60 requests at once, half to each gateway. Exactly 10 succeed: the Lua script runs atomically in Redis, so two processes can't both spend the last token.
- **Same policy:** every response reports the same `X-RateLimit-Limit`, and every `429` the same positive `Retry-After`. That catches gateways set up with different capacities, or refill rates that round to a different `Retry-After`.

With a bucket per gateway, 20 would succeed. Run against two local gateway processes sharing one Redis-compatible server (Memurai on Windows), both tests passed; with the second gateway on a different Redis database, both failed, with 20 requests getting through instead of 10. To run them yourself (the test resets its own two buckets):

```bash
docker compose -f docker-compose.yml -f docker-compose.ci.yml up -d --build redis backend gateway-a gateway-b
# once both gateways answer on :8001 and :8002
GATEWAY_URLS=http://localhost:8001,http://localhost:8002 REDIS_URL=redis://localhost:6379/0 \
  pytest tests/integration -v
```

### Load test (full 3-replica stack, one machine)

```bash
locust -f tests/locustfile.py --host http://localhost:8080
```

Recorded run: 100 users sharing **one API key**, 6 min 34 s. The full report is in [`docs/locust-report.html`](docs/locust-report.html).

| Metric | Value |
|---|---|
| Total requests | 56,902 |
| Allowed (`200`) | 751 |
| Rate-limited (`429`) | 56,151 |
| Aggregate throughput (whole stack) | 144.5 req/s |
| Latency p50 / p95 / p99 | 97 / 180 / 220 ms |
| Max latency | 197 s (a stall during the run; see limitations) |

**How to read the 751:** one shared bucket (capacity 20, refill 5/s) can admit at most `20 + 5·t` requests in `t` seconds of traffic (the bucket refills by Redis's clock; this run predates that change, but all three gateways ran on one host and shared its clock). Three independent per-replica buckets could admit three times that. The observed 751 is within the single-bucket bound and far below the three-bucket one. That is consistent with one shared quota, but it is not a controlled experiment: no per-replica breakdown was recorded.

## Project structure

```
app/
  main.py           FastAPI gateway: rate-limit middleware + proxy
  rate_limiter.py   Lua token bucket + circuit breaker + fallback policy
  config.py         Environment-driven settings
  mock_backend.py   Minimal backend for local testing
tests/
  test_rate_limiter.py   Correctness and concurrency (fakeredis + Lua)
  test_resilience.py     Circuit breaker and fail-open/closed behaviour
  test_identity.py       Client identity: API-key allowlist, proxy setup
  test_proxy.py          Upstream response forwarding
  integration/test_shared_quota.py   Two running gateways, one Redis, one quota
  locustfile.py          Load test
nginx/nginx.conf    least_conn across three gateways
docker-compose.yml  Redis + backend + 3 gateways + Nginx
docker-compose.ci.yml   CI overrides: two gateways published, a small bucket refilling at 0.01/s
.github/workflows/ci.yml   Unit tests, then the Docker build and the two-gateway job
```

## Technical implementation

**Token bucket script.** It reads the current time from Redis (`TIME`), so gateways with skewed clocks can't over-refill a bucket. It reads `tokens` and `last_refill` with `HMGET` and adds `elapsed × refill_rate` (capped at capacity). It decrements if enough tokens remain, then writes the state back and sets `EXPIRE` to `capacity / rate + 60` seconds. Because the script runs atomically, two concurrent calls can never both spend the last token.

**Circuit breaker.** It counts consecutive Redis failures. At the threshold it opens and skips Redis entirely for `CIRCUIT_OPEN_SECONDS`, so requests stop paying a connection-timeout penalty during an outage. When the window expires, exactly one request probes Redis while the rest keep the fallback: a success closes the circuit, and a failure re-opens it. A probe that never reports back expires after another window.

## Design decisions & trade-offs

| Decision | Why | Trade-off |
|---|---|---|
| Redis + Lua instead of a distributed lock | Atomic in one round trip; no lock contention | Couples enforcement to Redis availability |
| Token bucket instead of sliding-window log | O(1) state per client; allows realistic bursts | Less precise at window edges |
| Fail-open by default | A Redis outage shouldn't take the API down | Limits aren't enforced during the outage; set `FAIL_OPEN=false` to protect the backend instead |
| Stateless gateways | Replicas can be added or killed freely; no state to lose | Every request makes a Redis round trip |
| Pooled `httpx` client | Avoids a new TCP connection per proxied request | One more lifecycle to manage |

## Limitations & future work

These are known gaps in the current code, listed so a reviewer doesn't have to find them:

- **API keys are a static allowlist:** keys live in an environment variable and are compared as plain strings; there is no key rotation or per-key limit yet.
- **IP-based limiting is coarse:** clients behind one NAT share a bucket.
- **Trusted-proxy setup:** `FORWARDED_ALLOW_IPS=*` is only safe because gateways are reachable solely through Nginx. Exposing a gateway port directly would let clients spoof their IP.
- **Breaker state is per process:** each replica opens and probes independently.
- **Load-test stall:** the 197 s maximum latency hasn't been investigated yet.
- **Next steps:** per-route limits; Redis Sentinel or Cluster to remove the single point of failure.

## License

MIT — see [LICENSE](LICENSE).
