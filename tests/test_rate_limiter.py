import asyncio

import fakeredis.aioredis
import pytest

from app.rate_limiter import CircuitBreaker, TokenBucketLimiter


@pytest.fixture
async def limiter():
    fake = fakeredis.aioredis.FakeRedis(decode_responses=True)
    lim = TokenBucketLimiter.__new__(TokenBucketLimiter)
    lim._redis = fake
    lim._script = fake.register_script(
        __import__("app.rate_limiter", fromlist=["TOKEN_BUCKET_LUA"]).TOKEN_BUCKET_LUA
    )
    lim._breaker = CircuitBreaker(failure_threshold=3, open_seconds=5)
    yield lim
    await fake.aclose()


@pytest.mark.asyncio
async def test_allows_requests_within_capacity(limiter):
    result = await limiter.check("client-1", capacity=5, refill_rate=1)
    assert result.allowed is True
    assert result.tokens_remaining == 4


@pytest.mark.asyncio
async def test_rejects_once_bucket_is_empty(limiter):
    for _ in range(5):
        result = await limiter.check("client-2", capacity=5, refill_rate=0.001)
        assert result.allowed is True

    result = await limiter.check("client-2", capacity=5, refill_rate=0.001)
    assert result.allowed is False
    assert result.tokens_remaining < 1


@pytest.mark.asyncio
async def test_refills_over_time(limiter):
    for _ in range(5):
        await limiter.check("client-3", capacity=5, refill_rate=100)  # fast refill

    await asyncio.sleep(0.1)
    result = await limiter.check("client-3", capacity=5, refill_rate=100)
    assert result.allowed is True


@pytest.mark.asyncio
async def test_concurrent_requests_do_not_overshoot_capacity(limiter):
    """
    The core correctness property: fire 50 concurrent requests at a bucket with
    capacity 10 and a near-zero refill rate. Exactly 10 should be allowed, no
    matter how the coroutines interleave. This is the property a naive
    GET-then-SET implementation (no Lua) would fail under real concurrency.
    """
    results = await asyncio.gather(
        *[limiter.check("client-concurrent", capacity=10, refill_rate=0.0001) for _ in range(50)]
    )
    allowed_count = sum(1 for r in results if r.allowed)
    assert allowed_count == 10


@pytest.mark.asyncio
async def test_gateway_clock_skew_does_not_affect_refill(limiter, monkeypatch):
    # A gateway whose clock runs an hour ahead must not grant an hour's worth of refill:
    # the bucket refills by Redis's clock. Only the gateway module's clock is skewed here;
    # (fake) Redis keeps the real one, as a separate Redis server would.
    import time
    import types

    import app.rate_limiter as rl

    for _ in range(3):
        await limiter.check("client-skew", capacity=3, refill_rate=0.001)  # empty the bucket

    skewed = time.time() + 3600
    monkeypatch.setattr(rl, "time", types.SimpleNamespace(time=lambda: skewed))
    result = await limiter.check("client-skew", capacity=3, refill_rate=0.001)
    assert result.allowed is False


@pytest.mark.asyncio
async def test_independent_clients_have_independent_buckets(limiter):
    r1 = await limiter.check("client-a", capacity=1, refill_rate=0.0001)
    r2 = await limiter.check("client-b", capacity=1, refill_rate=0.0001)
    assert r1.allowed is True
    assert r2.allowed is True
