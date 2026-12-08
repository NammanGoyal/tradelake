-- Daily bars per symbol. Open/close are the first/last trade of the day; ties on
-- the timestamp are broken by trade_id so the result is deterministic.
-- VWAP = sum(price * size) / sum(size).
select
    symbol || '|' || strftime(trade_date, '%Y-%m-%d')   as ohlcv_id,
    symbol,
    trade_date,
    first(price order by traded_at, trade_id)           as open,
    max(price)                                          as high,
    min(price)                                          as low,
    last(price order by traded_at, trade_id)            as close,
    sum(size)                                           as volume,
    sum(notional) / sum(size)                           as vwap,
    sum(notional)                                       as notional,
    count(*)                                            as trade_count
from {{ ref('stg_trades') }}
group by symbol, trade_date
