"""
Distributed token bucket rate limiter.

Why Lua: a naive implementation does GET -> compute -> SET as three round trips.
Two gateway instances can interleave those steps and both allow a request that,
combined, should have been rejected (classic check-then-act race). Redis executes
Lua scripts atomically (single-threaded, no other command runs mid-script), so the
refill + check + decrement happens as one indivisible unit regardless of how many
gateway replicas are calling it concurrently.
"""

import time
from dataclasses import dataclass

import redis.asyncio as redis

from app.config import settings

# KEYS[1] = bucket key
# ARGV[1] = capacity
# ARGV[2] = refill_rate_per_sec
# ARGV[3] = requested tokens (usually 1)
#
# The clock comes from Redis (TIME), not from the calling gateway. If each replica
# passed its own time.time(), a replica with a fast clock would grant extra refill and
# a slow one would move last_refill backwards; one clock keeps every replica consistent.
# Calling TIME before a write is allowed because Redis 7 replicates script effects.
TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local bucket = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
  tokens = capacity
  last_refill = now
end

local elapsed = math.max(0, now - last_refill)
tokens = math.min(capacity, tokens + elapsed * refill_rate)

local allowed = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
end

redis.call("HMSET", key, "tokens", tokens, "last_refill", now)
-- expire the key well after it would naturally refill, so idle clients don't leak memory
redis.call("EXPIRE", key, math.ceil(capacity / refill_rate) + 60)

return {allowed, tokens}
"""


@dataclass
class RateLimitResult:
    allowed: bool
    tokens_remaining: float
    limited_by_fail_open: bool = False
    circuit_open: bool = False


class CircuitBreaker:
    """
    Minimal three-state circuit breaker (CLOSED / OPEN / HALF_OPEN).

    CLOSED: normal operation, every call goes to Redis.
    OPEN: Redis has failed enough times in a row that we stop calling it
          entirely and short-circuit to the configured fallback until the
          cooldown elapses. This is the part that saves you from paying a
          connection-timeout penalty on every request during an outage.
    HALF_OPEN: cooldown elapsed, let exactly one call through as a probe while
               every other caller keeps getting the fallback. If the probe
               succeeds, close the circuit; if it fails, reopen and reset the
               cooldown clock. A probe that never reports back (e.g. its
               request was cancelled) expires after another cooldown, so the
               breaker cannot get stuck.

    Safe without a lock: allow_call/record_* are synchronous and run on one
    asyncio event loop, so no two callers interleave inside them.
    """

    def __init__(self, failure_threshold: int, open_seconds: float):
        self.failure_threshold = failure_threshold
        self.open_seconds = open_seconds
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._probe_started_at: float | None = None

    def _state(self, now: float) -> str:
        if self._opened_at is None:
            return "closed"
        if now - self._opened_at >= self.open_seconds:
            return "half_open"
        return "open"

    def allow_call(self, now: float) -> bool:
        """Whether a real Redis call should be attempted right now."""
        state = self._state(now)
        if state != "half_open":
            return state == "closed"
        probe_pending = (
            self._probe_started_at is not None
            and now - self._probe_started_at < self.open_seconds
        )
        if probe_pending:
            return False
        self._probe_started_at = now
        return True

    def record_success(self):
        self._consecutive_failures = 0
        self._opened_at = None
        self._probe_started_at = None

    def record_failure(self, now: float):
        self._consecutive_failures += 1
        self._probe_started_at = None
        if self._consecutive_failures >= self.failure_threshold:
            self._opened_at = now


class TokenBucketLimiter:
    def __init__(self, redis_url: str = settings.REDIS_URL):
        self._redis = redis.from_url(redis_url, decode_responses=True)
        self._script = self._redis.register_script(TOKEN_BUCKET_LUA)
        self._breaker = CircuitBreaker(
            failure_threshold=settings.CIRCUIT_FAILURE_THRESHOLD,
            open_seconds=settings.CIRCUIT_OPEN_SECONDS,
        )

    def _fallback(self, circuit_open: bool) -> RateLimitResult:
        # Redis is down (or the circuit is open because it recently was).
        # FAIL_OPEN lets traffic through (protects availability); flipping
        # this to False protects the backend but takes it fully offline
        # whenever Redis has a bad day. Document whichever you pick — this
        # is the tradeoff interviewers will ask about.
        return RateLimitResult(
            allowed=settings.FAIL_OPEN,
            tokens_remaining=-1,
            limited_by_fail_open=True,
            circuit_open=circuit_open,
        )

    async def check(
        self,
        client_id: str,
        capacity: int = settings.BUCKET_CAPACITY,
        refill_rate: float = settings.REFILL_RATE_PER_SEC,
        cost: int = 1,
    ) -> RateLimitResult:
        now = time.time()

        if not self._breaker.allow_call(now):
            # Circuit is open — skip Redis entirely, no timeout penalty paid.
            return self._fallback(circuit_open=True)

        key = f"ratelimit:{client_id}"
        try:
            allowed, tokens_remaining = await self._script(
                keys=[key],
                args=[capacity, refill_rate, cost],
            )
            self._breaker.record_success()
            return RateLimitResult(allowed=bool(allowed), tokens_remaining=float(tokens_remaining))
        except (redis.RedisError, ConnectionError):
            self._breaker.record_failure(now)
            return self._fallback(circuit_open=False)

    async def close(self):
        await self._redis.aclose()


limiter = TokenBucketLimiter()
