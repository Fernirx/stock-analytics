from collections import OrderedDict
import copy
import random
import threading
import time
from typing import Any, Callable, Dict, Hashable, Optional, TypeVar

from app.core.config import settings

T = TypeVar("T")


class CacheOverloadedError(RuntimeError):
    """Raised when the number of concurrent distinct in-flight keys exceeds max_inflight."""


class _CacheEntry:
    __slots__ = ("value", "expires_at")

    def __init__(self, value: Any, expires_at: float):
        self.value = value
        self.expires_at = expires_at


class _InFlightCall:
    __slots__ = ("event", "result", "error")

    def __init__(self):
        self.event = threading.Event()
        self.result: Any = None
        self.error: Optional[BaseException] = None


class SingleflightCache:
    """Thread-safe in-process Singleflight request coalescer with bounded TTL/LRU cache."""

    def __init__(
        self,
        base_ttl: float = 1.0,
        max_cache_size: int = 128,
        max_inflight: int = 128,
        follower_timeout: Optional[float] = 10.0,
        jitter_ratio: float = 0.1,
        clock: Callable[[], float] = time.monotonic,
        rng: Callable[[float, float], float] = random.uniform,
    ):
        if base_ttl < 0:
            raise ValueError("base_ttl must be >= 0")
        if max_cache_size < 0:
            raise ValueError("max_cache_size must be >= 0")
        if max_inflight < 1:
            raise ValueError("max_inflight must be >= 1")
        if follower_timeout is not None and follower_timeout <= 0:
            raise ValueError("follower_timeout must be > 0 or None")
        if not 0.0 <= jitter_ratio <= 1.0:
            raise ValueError("jitter_ratio must be in [0.0, 1.0]")

        self._base_ttl = float(base_ttl)
        self._max_cache_size = int(max_cache_size)
        self._max_inflight = int(max_inflight)
        self._follower_timeout = follower_timeout
        self._jitter_ratio = float(jitter_ratio)
        self._clock = clock
        self._rng = rng

        self._lock = threading.Lock()
        self._cache: "OrderedDict[Hashable, _CacheEntry]" = OrderedDict()
        self._inflight: Dict[Hashable, _InFlightCall] = {}

        self._hits = 0
        self._misses = 0
        self._coalesced = 0
        self._errors = 0
        self._timeouts = 0
        self._evictions = 0
        self._overloads = 0

    def _compute_ttl(self) -> float:
        if self._base_ttl <= 0 or self._jitter_ratio <= 0:
            return self._base_ttl
        min_ttl = self._base_ttl * (1.0 - self._jitter_ratio)
        return self._rng(min_ttl, self._base_ttl)

    def get_or_load(self, key: Hashable, loader: Callable[[], T]) -> T:
        """Return a fresh isolated cached copy or coalesce concurrent misses for the same key."""
        with self._lock:
            now = self._clock()
            entry = self._cache.get(key)
            if entry is not None:
                if now < entry.expires_at:
                    self._cache.move_to_end(key)
                    self._hits += 1
                    cached_value = entry.value
                    # Return a copy outside the lock after capturing the immutable entry value.
                    return_from_cache = True
                else:
                    del self._cache[key]
                    return_from_cache = False
            else:
                return_from_cache = False

            if not return_from_cache:
                call = self._inflight.get(key)
                if call is not None:
                    self._coalesced += 1
                    is_leader = False
                else:
                    if len(self._inflight) >= self._max_inflight:
                        self._overloads += 1
                        raise CacheOverloadedError(
                            f"Max in-flight keys ({self._max_inflight}) exceeded for key {key!r}"
                        )
                    call = _InFlightCall()
                    self._inflight[key] = call
                    self._misses += 1
                    is_leader = True

        if return_from_cache:
            return copy.deepcopy(cached_value)

        if is_leader:
            error: Optional[BaseException] = None
            stored_copy: Any = None
            try:
                raw_value = loader()
                stored_copy = copy.deepcopy(raw_value)
            except BaseException as exc:
                error = exc
            finally:
                with self._lock:
                    if self._inflight.get(key) is call:
                        del self._inflight[key]
                    if error is not None:
                        self._errors += 1
                        call.error = error
                    else:
                        call.result = stored_copy
                        if self._base_ttl > 0 and self._max_cache_size > 0:
                            expires_at = self._clock() + self._compute_ttl()
                            self._cache[key] = _CacheEntry(value=stored_copy, expires_at=expires_at)
                            self._cache.move_to_end(key)
                            while len(self._cache) > self._max_cache_size:
                                self._cache.popitem(last=False)
                                self._evictions += 1
                    call.event.set()

            if error is not None:
                raise error
            return copy.deepcopy(stored_copy)

        finished = call.event.wait(timeout=self._follower_timeout)
        if not finished:
            with self._lock:
                self._timeouts += 1
            raise TimeoutError(
                f"Singleflight follower timed out after {self._follower_timeout}s for key {key!r}"
            )
        if call.error is not None:
            raise call.error
        return copy.deepcopy(call.result)

    def clear(self) -> None:
        """Clear cached entries (does not cancel active in-flight calls)."""
        with self._lock:
            self._cache.clear()

    def stats(self) -> Dict[str, int]:
        """Return a thread-safe snapshot of cache and singleflight metrics."""
        with self._lock:
            return {
                "hits": self._hits,
                "misses": self._misses,
                "coalesced": self._coalesced,
                "errors": self._errors,
                "timeouts": self._timeouts,
                "evictions": self._evictions,
                "overloads": self._overloads,
                "cache_size": len(self._cache),
                "inflight_size": len(self._inflight),
            }


_registry_lock = threading.Lock()
_overview_cache: Optional[SingleflightCache] = None
_candles_cache: Optional[SingleflightCache] = None


def get_overview_cache() -> SingleflightCache:
    """Return the shared process-wide SingleflightCache for analytics overview queries."""
    global _overview_cache
    with _registry_lock:
        if _overview_cache is None:
            _overview_cache = SingleflightCache(
                base_ttl=settings.OVERVIEW_CACHE_TTL_SECONDS,
                max_cache_size=settings.CACHE_MAX_SIZE,
                max_inflight=settings.CACHE_MAX_INFLIGHT,
                follower_timeout=settings.SINGLEFLIGHT_FOLLOWER_TIMEOUT_SECONDS,
            )
        return _overview_cache


def get_candles_cache() -> SingleflightCache:
    """Return the shared process-wide SingleflightCache for candlestick queries."""
    global _candles_cache
    with _registry_lock:
        if _candles_cache is None:
            _candles_cache = SingleflightCache(
                base_ttl=settings.CANDLES_CACHE_TTL_SECONDS,
                max_cache_size=settings.CACHE_MAX_SIZE,
                max_inflight=settings.CACHE_MAX_INFLIGHT,
                follower_timeout=settings.SINGLEFLIGHT_FOLLOWER_TIMEOUT_SECONDS,
            )
        return _candles_cache


def reset_caches() -> None:
    """Reset module-level cache singletons (intended for test isolation)."""
    global _overview_cache, _candles_cache
    with _registry_lock:
        _overview_cache = None
        _candles_cache = None
