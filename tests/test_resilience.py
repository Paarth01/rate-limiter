import time
from unittest.mock import AsyncMock

import pytest
import redis.exceptions

from app.rate_limiter import CircuitBreaker, TokenBucketLimiter


class TestCircuitBreaker:
    def test_starts_closed(self):
        cb = CircuitBreaker(failure_threshold=3, open_seconds=5)
        assert cb.allow_call(time.time()) is True

    def test_opens_after_threshold_failures(self):
        cb = CircuitBreaker(failure_threshold=3, open_seconds=5)
        now = time.time()
        cb.record_failure(now)
        cb.record_failure(now)
        assert cb.allow_call(now) is True  # still closed, only 2 failures
        cb.record_failure(now)
        assert cb.allow_call(now) is False  # 3rd failure trips it

    def test_stays_open_during_cooldown(self):
        cb = CircuitBreaker(failure_threshold=1, open_seconds=5)
        now = time.time()
        cb.record_failure(now)
        assert cb.allow_call(now + 1) is False
        assert cb.allow_call(now + 4.9) is False

    def test_half_opens_after_cooldown(self):
        cb = CircuitBreaker(failure_threshold=1, open_seconds=5)
        now = time.time()
        cb.record_failure(now)
        assert cb.allow_call(now + 5.1) is True  # cooldown elapsed, probe allowed

    def test_success_resets_failure_count(self):
        cb = CircuitBreaker(failure_threshold=3, open_seconds=5)
        now = time.time()
        cb.record_failure(now)
        cb.record_failure(now)
        cb.record_success()
        cb.record_failure(now)
        # only 1 failure since the reset — should still be closed
        assert cb.allow_call(now) is True


class TestLimiterFailureHandling:
    """
    Simulates a Redis outage by making the underlying script call raise, and
    checks the limiter degrades the way FAIL_OPEN/FAIL_OPEN=false says it
    should — and that after enough failures it stops calling Redis at all.
    """

    def _make_limiter_with_broken_redis(self):
        limiter = TokenBucketLimiter.__new__(TokenBucketLimiter)
        limiter._script = AsyncMock(side_effect=redis.exceptions.ConnectionError("down"))
        from app.rate_limiter import CircuitBreaker

        limiter._breaker = CircuitBreaker(failure_threshold=3, open_seconds=5)
        return limiter

    @pytest.mark.asyncio
    async def test_fails_open_when_configured(self, monkeypatch):
        from app import config

        monkeypatch.setattr(config.settings, "FAIL_OPEN", True)
        limiter = self._make_limiter_with_broken_redis()

        result = await limiter.check("client-x")
        assert result.allowed is True
        assert result.limited_by_fail_open is True

    @pytest.mark.asyncio
    async def test_fails_closed_when_configured(self, monkeypatch):
        from app import config

        monkeypatch.setattr(config.settings, "FAIL_OPEN", False)
        limiter = self._make_limiter_with_broken_redis()

        result = await limiter.check("client-x")
        assert result.allowed is False
        assert result.limited_by_fail_open is True

    @pytest.mark.asyncio
    async def test_circuit_opens_and_stops_calling_redis(self, monkeypatch):
        from app import config

        monkeypatch.setattr(config.settings, "FAIL_OPEN", True)
        limiter = self._make_limiter_with_broken_redis()

        # First 3 calls should each attempt Redis and fail.
        for _ in range(3):
            result = await limiter.check("client-y")
            assert result.circuit_open is False

        # 4th call: circuit should now be open, and the script should NOT
        # be called again — proving we skip the (expensive) Redis round trip.
        call_count_before = limiter._script.call_count
        result = await limiter.check("client-y")
        assert result.circuit_open is True
        assert limiter._script.call_count == call_count_before  # no new call made

    @pytest.mark.asyncio
    async def test_recovers_once_redis_comes_back(self, monkeypatch):
        from app import config

        monkeypatch.setattr(config.settings, "FAIL_OPEN", True)
        limiter = self._make_limiter_with_broken_redis()
        limiter._breaker.open_seconds = 0  # cooldown elapses immediately for the test

        for _ in range(3):
            await limiter.check("client-z")

        # Redis "comes back"
        limiter._script = AsyncMock(return_value=[1, 9])

        result = await limiter.check("client-z")
        assert result.allowed is True
        assert result.circuit_open is False
        assert result.limited_by_fail_open is False
