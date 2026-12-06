import logging
from datetime import datetime, timedelta
from typing import Optional
import pandas as pd
from vnstock import Market
from app.core.cache import SingleflightCache, get_candles_cache
from app.core.constants import DEFAULT_SYMBOLS
from app.core.database import get_clickhouse_client

logger = logging.getLogger("MarketDataService")


class MarketDataService:
    def __init__(self, cache: Optional[SingleflightCache] = None):
        self.market = Market(source="binance")
        self._cache = cache if cache is not None else get_candles_cache()

    @property
    def client(self):
        return get_clickhouse_client()

    def get_symbols(self):
        query = "SELECT DISTINCT symbol FROM stock_analytics.stock_ticks"
        try:
            result = self.client.query(query)
            symbols = [row[0] for row in result.result_rows if row[0]]
            return symbols if len(symbols) >= 4 else DEFAULT_SYMBOLS
        except Exception:
            return DEFAULT_SYMBOLS

    def get_latest_ticks(self, symbol: str = None, limit: int = 50, since: str = None):
        """Lấy các lệnh khớp gần nhất hoặc lấy các lệnh mới kể từ mốc thời gian since."""
        conditions = []
        params = {}
        if symbol:
            conditions.append("stock_ticks.symbol = %(symbol)s")
            params["symbol"] = symbol
        if since:
            conditions.append("stock_ticks.trade_time > %(since)s")
            params["since"] = since

        where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        order_clause = "ORDER BY stock_ticks.trade_time ASC" if since else "ORDER BY stock_ticks.trade_time DESC"
        limit_clause = f"LIMIT {limit}" if not since else "LIMIT 200"

        # Trả về cả trade_time chuẩn UTC (cho so sánh filter/since) và trade_time_vn (cho hiển thị sổ lệnh)
        query = f"""
            SELECT 
                symbol,
                price,
                volume,
                match_type,
                toString(stock_ticks.trade_time) AS trade_time,
                substring(toString(toTimeZone(stock_ticks.trade_time, 'Asia/Ho_Chi_Minh')), 12, 8) AS trade_time_vn
            FROM stock_analytics.stock_ticks
            {where_clause}
            {order_clause}
            {limit_clause}
        """
        result = self.client.query(query, parameters=params)
        columns = ["symbol", "price", "volume", "match_type", "trade_time", "trade_time_vn"]
        return [dict(zip(columns, row)) for row in result.result_rows]

    def get_candles(self, symbol: str, timeframe: str = "1m", limit: int = 120):
        """Truy vấn nến OHLCV từ ClickHouse (1m/5m/15m từ stock_candles_1m; 1h từ stock_candles_1h + fallback)."""
        tf_str = str(timeframe).lower().strip()
        tf_alias_map = {
            "1m": "1m",
            "5m": "5m",
            "15m": "15m",
            "1h": "1h",
            "60m": "1h",
        }
        b_interval = tf_alias_map.get(tf_str, "1m")
        interval_config = {
            "1m": ("INTERVAL 1 MINUTE", 1, "stock_candles_1m", 120),
            "5m": ("INTERVAL 5 MINUTE", 5, "stock_candles_1m", 72),
            "15m": ("INTERVAL 15 MINUTE", 15, "stock_candles_1m", 48),
            "1h": ("INTERVAL 1 HOUR", 60, "stock_candles_1h", 24),
        }
        interval_sql, interval_minutes, primary_table, max_limit = interval_config[b_interval]
        effective_limit = min(limit, max_limit)
        normalized_symbol = symbol.upper()
        cache_key = f"candles:{normalized_symbol}:{b_interval}:{effective_limit}"
        return self._cache.get_or_load(
            cache_key,
            lambda: self._load_candles(
                normalized_symbol, interval_sql, interval_minutes, primary_table, effective_limit
            ),
        )

    def _get_table_time_bounds(self, table_name: str):
        bounds_query = """
            SELECT min(min_time), max(max_time)
            FROM system.parts
            WHERE database = 'stock_analytics' AND table = %(table_name)s AND active = 1
        """
        try:
            rows = self.client.query(bounds_query, parameters={"table_name": table_name}).result_rows
            if rows and rows[0][0] and rows[0][1]:
                min_t, max_t = rows[0][0], rows[0][1]
                # Ignore epoch zero placeholders if system.parts has no DateTime range.
                if min_t.year > 1970 and max_t.year > 1970:
                    return min_t, max_t
        except Exception:
            pass
        return None, None

    def _query_candles_from_table(
        self,
        table_name: str,
        normalized_symbol: str,
        interval_sql: str,
        effective_limit: int,
        start_time: Optional[datetime] = None,
    ):
        time_filter = "AND candle_time >= %(start_time)s" if start_time is not None else ""
        ch_candle_query = f"""
            SELECT * FROM (
                SELECT
                    toUnixTimestamp(toStartOfInterval(candle_time, {interval_sql})) AS time,
                    argMinMerge(open_state) AS open,
                    max(high) AS high,
                    min(low) AS low,
                    argMaxMerge(close_state) AS close,
                    sum(volume) AS volume
                FROM stock_analytics.{table_name}
                WHERE symbol = %(symbol)s
                  {time_filter}
                GROUP BY time
                ORDER BY time DESC
                LIMIT %(limit)s
            ) ORDER BY time ASC
        """
        params = {"symbol": normalized_symbol, "limit": effective_limit}
        if start_time is not None:
            params["start_time"] = start_time

        candles = []
        ch_res = self.client.query(ch_candle_query, parameters=params)
        if ch_res and ch_res.result_rows:
            for r in ch_res.result_rows:
                cl = float(r[4])
                dec = 5 if cl < 0.1 else (4 if cl < 1 else 2)
                candles.append({
                    "time": int(r[0]),
                    "open": round(float(r[1]), dec),
                    "high": round(float(r[2]), dec),
                    "low": round(float(r[3]), dec),
                    "close": round(cl, dec),
                    "volume": round(float(r[5]), 4),
                })
        return candles

    def _fetch_candles_with_pruning(
        self,
        table_name: str,
        normalized_symbol: str,
        interval_sql: str,
        interval_minutes: int,
        effective_limit: int,
    ):
        min_time, max_time = self._get_table_time_bounds(table_name)
        start_time = None
        if max_time is not None and effective_limit > 0:
            min_buffer_minutes = 1440 if table_name == "stock_candles_1m" else 10080
            lookback_minutes = max(effective_limit * interval_minutes * 2, min_buffer_minutes)
            start_time = max_time - timedelta(minutes=lookback_minutes)

        candles = self._query_candles_from_table(
            table_name, normalized_symbol, interval_sql, effective_limit, start_time=start_time
        )

        # Fallback to unbounded scan only if older partitions exist and bounded window was sparse.
        if (
            start_time is not None
            and min_time is not None
            and start_time > min_time
            and len(candles) < effective_limit
        ):
            candles = self._query_candles_from_table(
                table_name, normalized_symbol, interval_sql, effective_limit, start_time=None
            )
        return candles

    def _load_candles(
        self,
        normalized_symbol: str,
        interval_sql: str,
        interval_minutes: int,
        primary_table: str,
        effective_limit: int,
    ):
        candles = []
        try:
            candles = self._fetch_candles_with_pruning(
                primary_table, normalized_symbol, interval_sql, interval_minutes, effective_limit
            )
        except Exception as e:
            logger.error(f"Lỗi query nến từ ClickHouse ({primary_table}): {e}")

        if not candles and primary_table != "stock_candles_1m":
            try:
                candles = self._fetch_candles_with_pruning(
                    "stock_candles_1m", normalized_symbol, interval_sql, interval_minutes, effective_limit
                )
            except Exception as e:
                logger.error(f"Lỗi fallback query nến từ stock_candles_1m: {e}")

        # Cập nhật giá nến mới nhất bằng tick gần nhất từ ClickHouse
        if candles:
            try:
                latest_tick_query = """
                    SELECT price, volume FROM stock_analytics.stock_ticks
                    WHERE symbol = %(symbol)s
                    ORDER BY stock_ticks.trade_time DESC
                    LIMIT 1
                """
                last_res = self.client.query(latest_tick_query, parameters={"symbol": normalized_symbol}).result_rows
                if last_res:
                    last_price = float(last_res[0][0])
                    dec = 5 if last_price < 0.1 else (4 if last_price < 1 else 2)
                    last_c = dict(candles[-1])
                    last_c["close"] = round(last_price, dec)
                    last_c["high"] = max(last_c["high"], round(last_price, dec))
                    last_c["low"] = min(last_c["low"], round(last_price, dec))
                    candles[-1] = last_c
            except Exception:
                pass

        return candles
