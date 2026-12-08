-- Close-to-close returns. The first day of each symbol has no previous close, so
-- its returns are NULL rather than 0 (0 would be a fake observation).
with bars as (
    select ohlcv_id, symbol, trade_date, close
    from {{ ref('fct_daily_ohlcv') }}
),

lagged as (
    select
        *,
        lag(close) over (partition by symbol order by trade_date) as prev_close
    from bars
)

select
    ohlcv_id,
    symbol,
    trade_date,
    close,
    prev_close,
    close / prev_close - 1      as simple_return,
    ln(close / prev_close)      as log_return
from lagged
