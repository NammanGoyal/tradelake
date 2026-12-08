-- Top-of-book quotes. Crossed quotes (bid > ask) are feed glitches and are dropped;
-- the raw quality gate records how many there were.
with source as (
    select * from {{ source('raw', 'quotes') }}
)

select
    upper(trim(symbol)) || '|' || strftime(ts, '%Y-%m-%dT%H:%M:%S.%f') as quote_id,
    ts                                  as quoted_at,
    cast(ts as date)                    as quote_date,
    upper(trim(symbol))                 as symbol,
    bid,
    ask,
    bid_size,
    ask_size,
    (bid + ask) / 2                     as mid,
    (ask - bid) / ((bid + ask) / 2) * 1e4 as spread_bps
from source
where bid > 0
  and bid <= ask
