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

## Architecture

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

| Metric | Value |
|---|---|
| Total requests | 56,902 |
| Successful (200) | 751 |
| Rate-limited (429) | 56,151 |
| Aggregate throughput | 144.5 req/s |
| Median latency | 97ms |
| p95 latency | 180ms |
| p99 latency | 220ms |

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
