"""
Several gateway processes, one Redis: do they enforce one quota?

The unit tests run the Lua script in fakeredis, inside one process. These tests send real HTTP
requests to running gateways and check that they draw from one bucket: with a bucket per
gateway, each gateway would let a full bucket through. CI's `shared-quota` job starts two
gateways with Docker Compose (docker-compose.ci.yml); to run them yourself, point these
variables at gateways configured the same way:

    GATEWAY_URLS=http://localhost:8001,http://localhost:8002   # two or more, comma-separated
    REDIS_URL=redis://localhost:6379/0                         # the Redis they share
    BUCKET_CAPACITY=10                                         # as the gateways are set

Every gateway listed is used. They must refill slowly enough that no token comes back during a
test (CI uses 0.01/s) and must allow the API keys used below. Skipped unless GATEWAY_URLS is
set; with REQUIRE_GATEWAYS=1 (as in CI) a missing or malformed GATEWAY_URLS fails instead.
"""

import os
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
import redis

RAW_URLS = os.getenv("GATEWAY_URLS")
URLS = [u.strip() for u in (RAW_URLS or "").split(",") if u.strip()]
CAPACITY = int(os.getenv("BUCKET_CAPACITY", "10"))

pytestmark = pytest.mark.skipif(
    RAW_URLS is None and os.getenv("REQUIRE_GATEWAYS") != "1",
    reason="set GATEWAY_URLS to two or more running gateways",
)


@pytest.fixture(autouse=True)
def gateways_listed():
    # Not a skip: a job that runs only these tests would otherwise pass without testing anything.
    assert len(URLS) >= 2, f"GATEWAY_URLS must list two or more gateways, comma-separated; got {RAW_URLS!r}"
    assert CAPACITY >= len(URLS), "each gateway should be able to admit a request"


def fresh_bucket(key: str) -> str:
    """Delete the key's bucket so each run starts full, then return the key."""
    redis.Redis.from_url(os.environ["REDIS_URL"]).delete(f"ratelimit:key:{key}")
    return key


@pytest.fixture
def client():
    with httpx.Client(timeout=10, limits=httpx.Limits(max_connections=100)) as c:
        yield c


def call(client: httpx.Client, url: str, key: str) -> dict:
    r = client.get(f"{url}/api/hello", headers={"x-api-key": key})
    return {
        "status": r.status_code,
        "served_by": r.headers.get("x-served-by"),
        "limit": r.headers.get("x-ratelimit-limit"),
        "remaining": r.headers.get("x-ratelimit-remaining"),
        "retry_after": r.headers.get("retry-after"),
        "degraded": r.headers.get("x-ratelimit-degraded"),
    }


def check_one_policy(results: list) -> None:
    """Every gateway reached Redis, reports the same capacity, and sends the same Retry-After."""
    assert not [r for r in results if r["degraded"]], "a gateway could not reach Redis"
    assert {r["limit"] for r in results} == {str(CAPACITY)}, "gateways disagree on the capacity"
    retry_after = [r["retry_after"] for r in results if r["status"] == 429]
    assert all(v and v.isdigit() and int(v) > 0 for v in retry_after), f"a 429 without a valid Retry-After: {retry_after}"
    # Retry-After is ceil(1 / refill rate) (app/main.py), so this catches gateways whose rates
    # round differently, not every difference in rate
    assert len(set(retry_after)) == 1, "gateways send different Retry-After values"


def test_gateways_count_down_one_bucket(client):
    key = fresh_bucket("ci-sequential")
    results = [call(client, URLS[i % len(URLS)], key) for i in range(3 * CAPACITY)]  # each gateway in turn

    check_one_policy(results)
    allowed = [r for r in results if r["status"] == 200]
    # a bucket per gateway would let a full bucket through each of them
    assert len(allowed) == CAPACITY, [r["status"] for r in results]
    assert all(r["status"] == 429 for r in results[CAPACITY:])
    # one countdown, whichever gateway served the request
    assert [int(r["remaining"]) for r in allowed] == list(range(CAPACITY - 1, -1, -1))
    assert len({r["served_by"] for r in allowed}) == len(URLS), "every gateway should have admitted requests"


def test_concurrent_requests_across_gateways_spend_each_token_once(client):
    key = fresh_bucket("ci-concurrent")
    with ThreadPoolExecutor(max_workers=6 * CAPACITY) as pool:
        results = list(pool.map(lambda i: call(client, URLS[i % len(URLS)], key), range(6 * CAPACITY)))

    check_one_policy(results)
    # every gateway took part (admitting or refusing); which one spends the tokens is a race,
    # so admission by every gateway is checked in the sequential test instead
    assert len({r["served_by"] for r in results}) == len(URLS)
    # the Lua script runs atomically in Redis, so concurrent calls from different processes
    # can't both spend the last token
    assert sum(r["status"] == 200 for r in results) == CAPACITY
    assert sum(r["status"] == 429 for r in results) == 5 * CAPACITY
