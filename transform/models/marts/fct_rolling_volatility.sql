-- Rolling realised volatility: sample standard deviation of daily log returns over
-- the last N trading days (var vol_window_days, default 20), annualised with
-- sqrt(252). NULL until a full window of returns exists.
{% set window_days = var('vol_window_days', 20) %}

with returns as (
    select ohlcv_id, symbol, trade_date, log_return
    from {{ ref('fct_daily_returns') }}
    where log_return is not null
),

windowed as (
    select
        *,
        count(log_return)       over w as window_obs,
        stddev_samp(log_return) over w as stdev_daily
    from returns
    window w as (
        partition by symbol
        order by trade_date
        rows between {{ window_days - 1 }} preceding and current row
    )
)

select
    ohlcv_id,
    symbol,
    trade_date,
    window_obs,
    case when window_obs = {{ window_days }} then stdev_daily end               as vol_daily,
    case when window_obs = {{ window_days }} then stdev_daily * sqrt(252) end   as vol_annualized
from windowed
