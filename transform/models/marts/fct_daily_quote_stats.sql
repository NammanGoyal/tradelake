-- Daily liquidity per symbol from valid quotes.
select
    symbol || '|' || strftime(quote_date, '%Y-%m-%d')  as ohlcv_id,
    symbol,
    quote_date                                         as trade_date,
    count(*)                                           as quote_count,
    avg(spread_bps)                                    as avg_spread_bps,
    median(spread_bps)                                 as median_spread_bps,
    avg(mid)                                           as avg_mid
from {{ ref('stg_quotes') }}
group by symbol, quote_date
