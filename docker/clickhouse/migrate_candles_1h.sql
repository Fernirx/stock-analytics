-- Migration script cho volume ClickHouse đã khởi tạo trước đó.
-- Bước 1 & 2 an toàn chạy lại nhiều lần (idempotent).
-- Bước 3 chỉ nên chạy MỘT LẦN khi bảng stock_candles_1h đang trống để tránh cộng lặp volume/trades_count.

CREATE TABLE IF NOT EXISTS stock_analytics.stock_candles_1h (
    symbol LowCardinality(String),
    candle_time DateTime,
    open_state AggregateFunction(argMin, Float64, DateTime),
    high SimpleAggregateFunction(max, Float64),
    low SimpleAggregateFunction(min, Float64),
    close_state AggregateFunction(argMax, Float64, DateTime),
    volume SimpleAggregateFunction(sum, Float64),
    trades_count SimpleAggregateFunction(sum, UInt64)
) ENGINE = AggregatingMergeTree()
PARTITION BY toYear(candle_time)
ORDER BY (symbol, candle_time);

CREATE MATERIALIZED VIEW IF NOT EXISTS stock_analytics.stock_candles_1h_mv
TO stock_analytics.stock_candles_1h AS
SELECT
    symbol,
    toStartOfInterval(candle_time, INTERVAL 1 HOUR) AS candle_time,
    argMinMergeState(open_state) AS open_state,
    max(high) AS high,
    min(low) AS low,
    argMaxMergeState(close_state) AS close_state,
    sum(volume) AS volume,
    sum(trades_count) AS trades_count
FROM stock_analytics.stock_candles_1m
GROUP BY symbol, candle_time;

-- Backfill dữ liệu lịch sử 1m -> 1h (chỉ chạy 1 lần khi bảng 1h còn trống):
INSERT INTO stock_analytics.stock_candles_1h
SELECT
    symbol,
    toStartOfInterval(candle_time, INTERVAL 1 HOUR) AS candle_time,
    argMinMergeState(open_state) AS open_state,
    max(high) AS high,
    min(low) AS low,
    argMaxMergeState(close_state) AS close_state,
    sum(volume) AS volume,
    sum(trades_count) AS trades_count
FROM stock_analytics.stock_candles_1m
GROUP BY symbol, candle_time;
