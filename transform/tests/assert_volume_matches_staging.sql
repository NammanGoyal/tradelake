-- Singular test: aggregation must not lose or invent shares. Total volume in the
-- daily bars equals total size in deduplicated staging trades.
select bars.total, trades.total
from (select sum(volume) as total from {{ ref('fct_daily_ohlcv') }}) as bars,
     (select sum(size)   as total from {{ ref('stg_trades') }})      as trades
where bars.total <> trades.total
