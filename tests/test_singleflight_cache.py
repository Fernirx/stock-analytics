import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import os
import sys
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import pytest
from fastapi.testclient import TestClient

from app.api.main import app
from app.api.modules.analytics.service import AnalyticsService
from app.api.modules.market_data.broadcaster import TickBroadcaster
from app.api.modules.market_data.service import MarketDataService
from app.core.cache import (
    CacheOverloadedError,
    SingleflightCache,
    get_candles_cache,
    get_overview_cache,
    reset_caches,
)


class FakeClock:
    def __init__(self, initial: float = 100.0):
        self._now = initial
        self._lock = threading.Lock()

    def __call__(self) -> float:
        with self._lock:
            return self._now

    def advance(self, seconds: float) -> None:
        with self._lock:
            self._now += seconds


@pytest.fixture(autouse=True)
def clean_singletons():
    reset_caches()
    yield
    reset_caches()


def test_singleflight_20_threads_same_key_executes_loader_once():
    cache = SingleflightCache(base_ttl=5.0, max_cache_size=16, max_inflight=16, jitter_ratio=0.0)
    calls = 0
    calls_lock = threading.Lock()
    barrier = threading.Barrier(20)
    loader_entered = threading.Event()
    allow_finish = threading.Event()

    def loader():
        nonlocal calls
        with calls_lock:
            calls += 1
        loader_entered.set()
        assert allow_finish.wait(timeout=3.0)
        return {"symbol": "BTCUSDT", "price": 70000.0}

    def worker():
        barrier.wait(timeout=3.0)
        return cache.get_or_load("overview:BTCUSDT", loader)

    with ThreadPoolExecutor(max_workers=20) as pool:
        futures = [pool.submit(worker) for _ in range(20)]
        assert loader_entered.wait(timeout=3.0)
        time.sleep(0.05)  # Give followers time to queue on the in-flight event.
        allow_finish.set()
        results = [f.result(timeout=3.0) for f in futures]

    assert calls == 1
    assert all(r == {"symbol": "BTCUSDT", "price": 70000.0} for r in results)
    stats = cache.stats()
    assert stats["misses"] == 1
    assert stats["coalesced"] == 19
    assert stats["inflight_size"] == 0


def test_singleflight_different_keys_execute_in_parallel():
    cache = SingleflightCache(base_ttl=5.0, max_cache_size=16, max_inflight=16, jitter_ratio=0.0)
    both_inside_loader = threading.Barrier(2, timeout=2.0)

    def loader_for(key_name: str):
        both_inside_loader.wait()  # Deadlocks/times out if a global lock is held across loader().
        return {"key": key_name}

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_a = pool.submit(cache.get_or_load, "keyA", lambda: loader_for("A"))
        f_b = pool.submit(cache.get_or_load, "keyB", lambda: loader_for("B"))
        assert f_a.result(timeout=3.0) == {"key": "A"}
        assert f_b.result(timeout=3.0) == {"key": "B"}


def test_singleflight_leader_error_propagates_and_allows_retry():
    cache = SingleflightCache(base_ttl=5.0, max_cache_size=16, max_inflight=16, jitter_ratio=0.0)
    attempts = 0
    attempts_lock = threading.Lock()
    barrier = threading.Barrier(5)
    allow_fail = threading.Event()

    def flaky_loader():
        nonlocal attempts
        with attempts_lock:
            attempts += 1
            current = attempts
        if current == 1:
            assert allow_fail.wait(timeout=3.0)
            raise RuntimeError("ClickHouse temporary error")
        return {"ok": True}

    def worker():
        barrier.wait(timeout=3.0)
        return cache.get_or_load("k1", flaky_loader)

    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = [pool.submit(worker) for _ in range(5)]
        time.sleep(0.05)
        allow_fail.set()
        errors = []
        for f in futures:
            with pytest.raises(RuntimeError, match="ClickHouse temporary error"):
                f.result(timeout=3.0)
            errors.append(True)

    assert len(errors) == 5
    assert attempts == 1
    assert cache.stats()["inflight_size"] == 0
    assert cache.stats()["cache_size"] == 0

    # Subsequent request after leader failure must cleanly retry and populate cache.
    assert cache.get_or_load("k1", flaky_loader) == {"ok": True}
    assert attempts == 2
    assert cache.stats()["errors"] == 1


def test_follower_timeout_does_not_cancel_leader():
    cache = SingleflightCache(
        base_ttl=5.0,
        max_cache_size=16,
        max_inflight=16,
        follower_timeout=0.05,
        jitter_ratio=0.0,
    )
    leader_started = threading.Event()
    allow_leader_finish = threading.Event()

    def slow_loader():
        leader_started.set()
        assert allow_leader_finish.wait(timeout=3.0)
        return {"value": 42}

    with ThreadPoolExecutor(max_workers=2) as pool:
        leader_future = pool.submit(cache.get_or_load, "slow-key", slow_loader)
        assert leader_started.wait(timeout=3.0)

        follower_future = pool.submit(cache.get_or_load, "slow-key", slow_loader)
        with pytest.raises(TimeoutError):
            follower_future.result(timeout=2.0)

        # Leader is still running undisturbed; let it finish now.
        allow_leader_finish.set()
        assert leader_future.result(timeout=3.0) == {"value": 42}

    # Cache should now be populated by the completed leader.
    assert cache.get_or_load("slow-key", lambda: pytest.fail("Should hit cache")) == {"value": 42}
    assert cache.stats()["timeouts"] == 1
    assert cache.stats()["hits"] == 1


def test_ttl_expiration_and_bounded_downward_jitter():
    clock = FakeClock(initial=1000.0)
    # Deterministic rng picking the lower bound [0.9 * base_ttl, base_ttl].
    cache = SingleflightCache(
        base_ttl=10.0,
        max_cache_size=16,
        max_inflight=16,
        jitter_ratio=0.1,
        clock=clock,
        rng=lambda low, high: low,
    )

    calls = 0

    def loader():
        nonlocal calls
        calls += 1
        return {"seq": calls}

    assert cache.get_or_load("k", loader) == {"seq": 1}
    clock.advance(8.9)  # Still < 9.0s (0.9 * 10.0)
    assert cache.get_or_load("k", loader) == {"seq": 1}
    assert calls == 1

    clock.advance(0.1)  # At 9.0s -> expired at downward jitter boundary
    assert cache.get_or_load("k", loader) == {"seq": 2}
    assert calls == 2

    # Even if rng picks the upper bound, TTL never exceeds base_ttl (10.0s).
    upper_cache = SingleflightCache(
        base_ttl=10.0,
        max_cache_size=16,
        max_inflight=16,
        jitter_ratio=0.1,
        clock=clock,
        rng=lambda low, high: high,
    )
    upper_calls = 0

    def upper_loader():
        nonlocal upper_calls
        upper_calls += 1
        return {"seq": upper_calls}

    assert upper_cache.get_or_load("k", upper_loader) == {"seq": 1}
    clock.advance(9.99)
    assert upper_cache.get_or_load("k", upper_loader) == {"seq": 1}
    clock.advance(0.01)  # Exactly at base_ttl -> expired
    assert upper_cache.get_or_load("k", upper_loader) == {"seq": 2}
    assert upper_calls == 2


def test_lru_eviction_respects_max_cache_size():
    cache = SingleflightCache(base_ttl=60.0, max_cache_size=2, max_inflight=16, jitter_ratio=0.0)
    loads = []

    def make_loader(name: str):
        def _load():
            loads.append(name)
            return {"name": name}
        return _load

    assert cache.get_or_load("A", make_loader("A")) == {"name": "A"}
    assert cache.get_or_load("B", make_loader("B")) == {"name": "B"}
    # Touch A so B becomes least recently used.
    assert cache.get_or_load("A", make_loader("A")) == {"name": "A"}
    assert cache.get_or_load("C", make_loader("C")) == {"name": "C"}

    assert cache.stats()["cache_size"] == 2
    assert cache.stats()["evictions"] == 1
    assert cache.get_or_load("A", make_loader("A")) == {"name": "A"}
    assert cache.get_or_load("C", make_loader("C")) == {"name": "C"}
    assert loads == ["A", "B", "C"]

    # B was evicted, so loading B triggers a fresh load.
    assert cache.get_or_load("B", make_loader("B")) == {"name": "B"}
    assert loads == ["A", "B", "C", "B"]


def test_max_inflight_rejects_new_keys_but_allows_existing_key_followers():
    cache = SingleflightCache(base_ttl=5.0, max_cache_size=16, max_inflight=1, jitter_ratio=0.0)
    leader_entered = threading.Event()
    allow_finish = threading.Event()

    def slow_loader():
        leader_entered.set()
        assert allow_finish.wait(timeout=3.0)
        return {"k": "k1"}

    with ThreadPoolExecutor(max_workers=3) as pool:
        leader = pool.submit(cache.get_or_load, "k1", slow_loader)
        assert leader_entered.wait(timeout=3.0)

        # Follower of existing in-flight key k1 must still be allowed to coalesce.
        follower = pool.submit(cache.get_or_load, "k1", slow_loader)

        # New distinct key k2 exceeds max_inflight=1 and must fail fast.
        with pytest.raises(CacheOverloadedError):
            cache.get_or_load("k2", lambda: {"k": "k2"})

        allow_finish.set()
        assert leader.result(timeout=3.0) == {"k": "k1"}
        assert follower.result(timeout=3.0) == {"k": "k1"}

    # Once k1 finishes, k2 can proceed cleanly.
    assert cache.get_or_load("k2", lambda: {"k": "k2"}) == {"k": "k2"}
    assert cache.stats()["overloads"] == 1


def test_object_isolation_across_leader_follower_and_cache_hit():
    cache = SingleflightCache(base_ttl=10.0, max_cache_size=16, max_inflight=16, jitter_ratio=0.0)
    loader_entered = threading.Event()
    allow_finish = threading.Event()
    retained_ref = {"items": [{"price": 100.0}]}

    def loader():
        loader_entered.set()
        assert allow_finish.wait(timeout=3.0)
        return retained_ref

    with ThreadPoolExecutor(max_workers=2) as pool:
        leader_f = pool.submit(cache.get_or_load, "iso", loader)
        assert loader_entered.wait(timeout=3.0)
        follower_f = pool.submit(cache.get_or_load, "iso", loader)
        time.sleep(0.05)
        allow_finish.set()

        leader_res = leader_f.result(timeout=3.0)
        follower_res = follower_f.result(timeout=3.0)

    # Mutate original reference inside loader, leader result, and follower result.
    retained_ref["items"].append({"price": 999.0})
    leader_res["items"][0]["price"] = -1.0
    follower_res["items"].clear()

    hit_1 = cache.get_or_load("iso", lambda: pytest.fail("Should hit cache"))
    assert hit_1 == {"items": [{"price": 100.0}]}

    hit_1["items"][0]["price"] = -999.0
    hit_2 = cache.get_or_load("iso", lambda: pytest.fail("Should hit cache"))
    assert hit_2 == {"items": [{"price": 100.0}]}


def test_analytics_service_singleflight_and_shared_singleton(monkeypatch):
    mock_client = MagicMock()
    barrier = threading.Barrier(10)
    query_lock = threading.Lock()
    query_count = 0

    def fake_query(sql, parameters=None):
        nonlocal query_count
        with query_lock:
            query_count += 1
        if "system.parts" in sql:
            time.sleep(0.05)
            return SimpleNamespace(result_rows=[[None]])
        if "count() AS total_trades" in sql:
            return SimpleNamespace(result_rows=[[10, 5.0, 70000.0, 69000.0, 71000.0, 70500.0, 1.5, 3.0, 2.0]])
        if "stock_orderflow_5m" in sql:
            return SimpleNamespace(result_rows=[["BTCUSDT", 5.0, 350000.0, 70000.0, 0.0]])
        if "GROUP BY symbol, match_type" in sql:
            return SimpleNamespace(result_rows=[["BTCUSDT", "B", 210000.0]])
        if "price_bin" in sql:
            return SimpleNamespace(result_rows=[[69000.0, 2.0]])
        return SimpleNamespace(result_rows=[])

    mock_client.query.side_effect = fake_query
    monkeypatch.setattr("app.api.modules.analytics.service.get_clickhouse_client", lambda: mock_client)

    service_from_router = AnalyticsService()
    broadcaster = TickBroadcaster()
    # Both default to the shared lazy singleton overview cache.
    assert service_from_router._cache is get_overview_cache()
    assert broadcaster._analytics_service._cache is service_from_router._cache

    def worker():
        barrier.wait(timeout=3.0)
        return service_from_router.get_overview("BTCUSDT")

    with ThreadPoolExecutor(max_workers=10) as pool:
        results = [f.result(timeout=5.0) for f in [pool.submit(worker) for _ in range(10)]]

    assert all(r["symbol"] == "BTCUSDT" and r["kpi"]["total_trades"] == 10 for r in results)
    # 1 anchor_query + 4 sub-queries = 5 SQL calls total instead of 50.
    assert query_count == 5

    # Case sensitivity preserved in key to match SQL semantics.
    service_from_router.get_overview("btcusdt")
    assert query_count == 10


def test_market_data_candles_routing_and_60m_alias_sharing(monkeypatch):
    mock_client = MagicMock()
    query_calls = []

    def fake_query(sql, parameters=None):
        query_calls.append((sql, parameters))
        if "system.parts" in sql:
            return SimpleNamespace(result_rows=[[None, None]])
        if "stock_candles_1m" in sql or "stock_candles_1h" in sql:
            return SimpleNamespace(result_rows=[[1700000000, 100.0, 105.0, 99.0, 102.0, 12.5]])
        if "stock_ticks" in sql:
            return SimpleNamespace(result_rows=[[103.0, 1.0]])
        return SimpleNamespace(result_rows=[])

    mock_client.query.side_effect = fake_query
    monkeypatch.setattr("app.api.modules.market_data.service.get_clickhouse_client", lambda: mock_client)

    service = MarketDataService()
    assert service._cache is get_candles_cache()

    barrier = threading.Barrier(10)

    def worker():
        barrier.wait(timeout=3.0)
        return service.get_candles("btcusdt", timeframe="5m", limit=200)

    with ThreadPoolExecutor(max_workers=10) as pool:
        results = [f.result(timeout=5.0) for f in [pool.submit(worker) for _ in range(10)]]

    assert all(len(r) == 1 and r[0]["close"] == 103.0 for r in results)
    # 1 system.parts bounds + 1 stock_candles_1m + 1 latest tick overlay = 3 SQL calls total.
    assert len(query_calls) == 3
    assert "stock_candles_1m" in query_calls[1][0]

    # Same normalized symbol, interval, and capped effective_limit (72) must hit cache.
    service.get_candles("BTCUSDT", timeframe="5m", limit=72)
    assert len(query_calls) == 3

    # 1h routes to stock_candles_1h with limit=24; 60m normalizes to 1h and shares the cache.
    res_1h = service.get_candles("BTCUSDT", timeframe="1h", limit=200)
    assert len(query_calls) == 6
    assert "stock_candles_1h" in query_calls[4][0]
    assert query_calls[4][1]["limit"] == 24

    res_60m = service.get_candles("BTCUSDT", timeframe="60m", limit=200)
    assert res_60m == res_1h
    assert len(query_calls) == 6


def test_market_data_time_bounded_partition_pruning_and_sparse_fallback(monkeypatch):
    mock_client = MagicMock()
    executed = []
    min_t = datetime(2025, 1, 1, 0, 0, 0)
    max_t = datetime(2026, 1, 1, 0, 0, 0)

    def dense_query(sql, parameters=None):
        executed.append((sql, parameters))
        if "system.parts" in sql:
            return SimpleNamespace(result_rows=[[min_t, max_t]])
        if "stock_candles_1h" in sql:
            return SimpleNamespace(
                result_rows=[[1767225600 - i * 3600, 100.0, 105.0, 99.0, 102.0, 10.0] for i in range(24)]
            )
        if "stock_ticks" in sql:
            return SimpleNamespace(result_rows=[[103.0, 1.0]])
        return SimpleNamespace(result_rows=[])

    mock_client.query.side_effect = dense_query
    monkeypatch.setattr("app.api.modules.market_data.service.get_clickhouse_client", lambda: mock_client)

    service = MarketDataService(cache=SingleflightCache(base_ttl=0.0))
    candles = service.get_candles("BTCUSDT", timeframe="1h", limit=24)
    assert len(candles) == 24
    # Dense 1-year table: 1 bounds query + 1 bounded 1h query + 1 latest tick (no unbounded fallback).
    assert len(executed) == 3
    assert "candle_time >= %(start_time)s" in executed[1][0]
    assert executed[1][1]["start_time"] == datetime(2025, 12, 25, 0, 0, 0)

    # Sparse symbol within a 1-year table (< 24 candles in bounded window) triggers unbounded fallback once.
    executed.clear()
    candle_calls = 0

    def sparse_query(sql, parameters=None):
        nonlocal candle_calls
        executed.append((sql, parameters))
        if "system.parts" in sql:
            return SimpleNamespace(result_rows=[[min_t, max_t]])
        if "stock_candles_1h" in sql:
            candle_calls += 1
            if candle_calls == 1:
                return SimpleNamespace(result_rows=[[1767225600, 100.0, 105.0, 99.0, 102.0, 10.0]])
            return SimpleNamespace(
                result_rows=[[1767225600 - i * 86400, 100.0, 105.0, 99.0, 102.0, 10.0] for i in range(10)]
            )
        if "stock_ticks" in sql:
            return SimpleNamespace(result_rows=[[103.0, 1.0]])
        return SimpleNamespace(result_rows=[])

    mock_client.query.side_effect = sparse_query
    sparse_candles = service.get_candles("ADAUSDT", timeframe="1h", limit=24)
    assert len(sparse_candles) == 10
    assert candle_calls == 2
    assert "candle_time >= %(start_time)s" in executed[1][0]
    assert "candle_time >= %(start_time)s" not in executed[2][0]


def test_market_data_1h_falls_back_to_1m_when_1h_unavailable(monkeypatch):
    mock_client = MagicMock()
    queried_tables = []

    def fake_query(sql, parameters=None):
        if "system.parts" in sql:
            return SimpleNamespace(result_rows=[[None, None]])
        if "stock_candles_1h" in sql:
            queried_tables.append("stock_candles_1h")
            raise RuntimeError("UNKNOWN_TABLE stock_candles_1h")
        if "stock_candles_1m" in sql:
            queried_tables.append("stock_candles_1m")
            return SimpleNamespace(result_rows=[[1700000000, 100.0, 105.0, 99.0, 102.0, 12.5]])
        if "stock_ticks" in sql:
            return SimpleNamespace(result_rows=[[103.0, 1.0]])
        return SimpleNamespace(result_rows=[])

    mock_client.query.side_effect = fake_query
    monkeypatch.setattr("app.api.modules.market_data.service.get_clickhouse_client", lambda: mock_client)

    service = MarketDataService(cache=SingleflightCache(base_ttl=0.0))
    candles = service.get_candles("BTCUSDT", timeframe="1h", limit=24)
    assert len(candles) == 1
    assert queried_tables == ["stock_candles_1h", "stock_candles_1m"]


def test_broadcaster_set_symbol_offloads_overview_off_event_loop():
    broadcaster = TickBroadcaster()
    observed_threads = []
    event_loop_thread = threading.current_thread().ident

    def fake_get_overview(symbol: str):
        observed_threads.append(threading.current_thread().ident)
        return {"symbol": symbol, "kpi": {}}

    broadcaster._analytics_service.get_overview = fake_get_overview

    ws = MagicMock()
    sent_payloads = []

    async def fake_send_json(payload):
        sent_payloads.append(payload)

    ws.send_json = fake_send_json

    asyncio.run(broadcaster.set_symbol(ws, "ETHUSDT"))

    assert len(observed_threads) == 1
    assert observed_threads[0] != event_loop_thread
    assert sent_payloads == [{"type": "overview", "symbol": "ETHUSDT", "data": {"symbol": "ETHUSDT", "kpi": {}}}]


def test_fastapi_endpoints_preserve_response_schema_and_deduplicate(monkeypatch):
    import app.api.modules.analytics.router as analytics_router
    import app.api.modules.market_data.router as market_data_router

    mock_client = MagicMock()
    query_lock = threading.Lock()
    query_count = 0

    def fake_query(sql, parameters=None):
        nonlocal query_count
        with query_lock:
            query_count += 1
        if "system.parts" in sql:
            return SimpleNamespace(result_rows=[[None, None]])
        if "count() AS total_trades" in sql:
            return SimpleNamespace(result_rows=[[5, 2.0, 68000.0, 67500.0, 68500.0, 68200.0, 0.8, 1.2, 0.8]])
        if "stock_orderflow_5m" in sql:
            return SimpleNamespace(result_rows=[["BTCUSDT", 2.0, 136000.0, 68000.0, 0.0]])
        if "GROUP BY symbol, match_type" in sql:
            return SimpleNamespace(result_rows=[["BTCUSDT", "B", 81600.0]])
        if "price_bin" in sql:
            return SimpleNamespace(result_rows=[[67500.0, 1.0]])
        if "stock_candles_1m" in sql:
            return SimpleNamespace(result_rows=[[1700000000, 100.0, 105.0, 99.0, 102.0, 12.5]])
        if "stock_ticks" in sql:
            return SimpleNamespace(result_rows=[[103.0, 1.0]])
        return SimpleNamespace(result_rows=[])

    mock_client.query.side_effect = fake_query
    monkeypatch.setattr("app.api.modules.analytics.service.get_clickhouse_client", lambda: mock_client)
    monkeypatch.setattr("app.api.modules.market_data.service.get_clickhouse_client", lambda: mock_client)

    # Rebind router services to fresh caches for clean HTTP integration test.
    orig_overview_cache = analytics_router.service._cache
    orig_candles_cache = market_data_router.service._cache
    analytics_router.service._cache = SingleflightCache(base_ttl=5.0, jitter_ratio=0.0)
    market_data_router.service._cache = SingleflightCache(base_ttl=5.0, jitter_ratio=0.0)
    try:
        client = TestClient(app)

        r1 = client.get("/api/v1/analytics/overview?symbol=BTCUSDT")
        r2 = client.get("/api/v1/analytics/overview?symbol=btcusdt")
        assert r1.status_code == 200 and r2.status_code == 200
        assert set(r1.json().keys()) == {"symbol", "kpi", "top_ranking", "pie_ratio", "sankey", "distribution"}
        assert query_count == 5

        c1 = client.get("/api/v1/market-data/candles/BTCUSDT?interval=5&limit=100")
        c2 = client.get("/api/v1/market-data/candles/BTCUSDT?timeframe=5m&limit=72")
        assert c1.status_code == 200 and c2.status_code == 200
        assert c1.json()["timeframe"] == "5m"
        assert c2.json()["timeframe"] == "5m"
        assert c1.json()["data"] == c2.json()["data"]
        assert query_count == 8
    finally:
        analytics_router.service._cache = orig_overview_cache
        market_data_router.service._cache = orig_candles_cache
