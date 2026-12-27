"""
Two gateway processes, one Redis: do they enforce one quota?

The unit tests run the Lua script in fakeredis, inside one process. These tests send real HTTP
requests to two running gateways and check that they draw from one bucket: with a bucket per
gateway, twice as many requests would get through. CI's `shared-quota` job starts the gateways
with Docker Compose (docker-compose.ci.yml); to run them yourself, point these variables at
gateways configured the same way:

    GATEWAY_URLS=http://localhost:8001,http://localhost:8002   # two or more gateways
    REDIS_URL=redis://localhost:6379/0                         # the Redis they share
    BUCKET_CAPACITY=10                                         # as the gateways are set

The gateways must refill slowly enough that no token comes back during a test (CI uses 0.01/s)
and must allow the API keys used below. Skipped unless GATEWAY_URLS is set.
"""

import os
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
import redis

URLS = [u.strip() for u in os.getenv("GATEWAY_URLS", "").split(",") if u.strip()]
CAPACITY = int(os.getenv("BUCKET_CAPACITY", "10"))

pytestmark = pytest.mark.skipif(len(URLS) < 2, reason="set GATEWAY_URLS to two or more running gateways")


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
        "remaining": r.headers.get("x-ratelimit-remaining"),
        "degraded": r.headers.get("x-ratelimit-degraded"),
    }


def test_gateways_count_down_one_bucket(client):
    key = fresh_bucket("ci-sequential")
    results = [call(client, URLS[i % 2], key) for i in range(3 * CAPACITY)]  # alternate between gateways

    assert not [r for r in results if r["degraded"]], "a gateway could not reach Redis"
    allowed = [r for r in results if r["status"] == 200]
    # a bucket per gateway would let 2 x CAPACITY through
    assert len(allowed) == CAPACITY, [r["status"] for r in results]
    assert all(r["status"] == 429 for r in results[CAPACITY:])
    # one countdown, whichever gateway served the request
    assert [int(r["remaining"]) for r in allowed] == list(range(CAPACITY - 1, -1, -1))
    assert len({r["served_by"] for r in allowed}) == 2, "both gateways should have admitted requests"


def test_concurrent_requests_across_gateways_spend_each_token_once(client):
    key = fresh_bucket("ci-concurrent")
    with ThreadPoolExecutor(max_workers=6 * CAPACITY) as pool:
        results = list(pool.map(lambda i: call(client, URLS[i % 2], key), range(6 * CAPACITY)))

    assert not [r for r in results if r["degraded"]], "a gateway could not reach Redis"
    assert len({r["served_by"] for r in results}) == 2
    # the Lua script runs atomically in Redis, so concurrent calls from different processes
    # can't both spend the last token
    assert sum(r["status"] == 200 for r in results) == CAPACITY
    assert sum(r["status"] == 429 for r in results) == 5 * CAPACITY
