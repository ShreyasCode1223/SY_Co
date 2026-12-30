"""Reusable Redis Sliding-Window Log Rate Limiter (atomic Lua script, fail-open).

Uses a Redis Sorted Set per identifier:
  - score  = request timestamp in milliseconds
  - member = unique "<now_ms>-<uuid_hex>" so simultaneous requests don't collide

Inside a single atomic Lua script execution:
  1. Remove entries older than (now_ms - window_ms) via ZREMRANGEBYSCORE.
  2. Count remaining entries in the active window via ZCARD.
  3. If count >= max_requests:
       - Fetch oldest entry timestamp to compute exact Retry-After seconds.
       - Return {0, count, 0, retry_after_sec} without adding the rejected request.
  4. Otherwise:
       - ZADD now_ms member
       - PEXPIRE key window_ms
       - Return {1, count + 1, max_requests - (count + 1), 0}
"""

from __future__ import annotations

import logging
import math
import time
import uuid
from dataclasses import dataclass

import redis.asyncio as redis

from shared.logging_utils import get_trace_id

_SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local max_requests = tonumber(ARGV[3])
local member = ARGV[4]

local window_start = now_ms - window_ms
redis.call('ZREMRANGEBYSCORE', key, '-inf', window_start)

local current_count = redis.call('ZCARD', key)
if current_count >= max_requests then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_after_ms = window_ms
    if oldest and #oldest == 2 then
        local oldest_ms = tonumber(oldest[2])
        retry_after_ms = math.max(1000, (oldest_ms + window_ms) - now_ms)
    end
    local retry_after_sec = math.ceil(retry_after_ms / 1000)
    return {0, current_count, 0, retry_after_sec}
end

redis.call('ZADD', key, now_ms, member)
redis.call('PEXPIRE', key, window_ms)
local new_count = current_count + 1
local remaining = math.max(0, max_requests - new_count)
return {1, new_count, remaining, 0}
"""


@dataclass(frozen=True)
class RateLimitResult:
    allowed: bool
    limit: int
    current_count: int
    remaining: int
    retry_after_seconds: int
    key: str
    failed_open: bool = False


class SlidingWindowRateLimiter:
    """Async Redis sliding-window log rate limiter with fail-open resilience."""

    def __init__(
        self,
        redis_client: redis.Redis,
        logger: logging.Logger,
        key_prefix: str = "ratelimit:orders",
        max_requests: int = 5,
        window_seconds: int = 10,
        enabled: bool = True,
    ) -> None:
        self.redis = redis_client
        self.logger = logger
        self.key_prefix = key_prefix
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self.window_ms = window_seconds * 1000
        self.enabled = enabled

    async def check(self, identifier: str) -> RateLimitResult:
        normalized = (identifier or "unknown").strip().lower()
        key = f"{self.key_prefix}:{normalized}"
        trace_id = get_trace_id()

        if not self.enabled:
            return RateLimitResult(
                allowed=True,
                limit=self.max_requests,
                current_count=0,
                remaining=self.max_requests,
                retry_after_seconds=0,
                key=key,
            )

        now_ms = int(time.time() * 1000)
        member = f"{now_ms}-{uuid.uuid4().hex[:8]}"

        try:
            raw = await self.redis.eval(
                _SLIDING_WINDOW_LUA,
                1,
                key,
                str(now_ms),
                str(self.window_ms),
                str(self.max_requests),
                member,
            )
            allowed_int, count, remaining, retry_after = (int(raw[0]), int(raw[1]), int(raw[2]), int(raw[3]))
            allowed = allowed_int == 1
            if not allowed:
                retry_after = max(1, int(math.ceil(retry_after)))
                self.logger.warning(
                    "Rate limit exceeded for POST /orders",
                    extra={
                        "extra_data": {
                            "trace_id": trace_id,
                            "rate_limit_key": key,
                            "identifier": normalized,
                            "current_count": count,
                            "limit": self.max_requests,
                            "window_seconds": self.window_seconds,
                            "retry_after_seconds": retry_after,
                        }
                    },
                )
            return RateLimitResult(
                allowed=allowed,
                limit=self.max_requests,
                current_count=count,
                remaining=remaining,
                retry_after_seconds=retry_after,
                key=key,
            )
        except Exception as exc:
            # Fail-open: never let a transient Redis blip take down checkout.
            self.logger.warning(
                "Rate limiter Redis error; failing open",
                extra={
                    "extra_data": {
                        "trace_id": trace_id,
                        "rate_limit_key": key,
                        "identifier": normalized,
                        "error": str(exc),
                    }
                },
            )
            return RateLimitResult(
                allowed=True,
                limit=self.max_requests,
                current_count=0,
                remaining=self.max_requests,
                retry_after_seconds=0,
                key=key,
                failed_open=True,
            )
