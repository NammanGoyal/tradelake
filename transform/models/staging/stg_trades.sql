-- One row per trade. Upstream retries replay some trades verbatim, so keep exactly
-- one copy per trade_id (the most recently ingested one).
with source as (
    select * from {{ source('raw', 'trades') }}
),

ranked as (
    select
        *,
        row_number() over (
            partition by trade_id
            order by _ingested_at desc, _source_file
        ) as copy_rank
    from source
)

select
    trade_id,
    ts                      as traded_at,
    cast(ts as date)        as trade_date,
    upper(trim(symbol))     as symbol,
    price,
    size,
    price * size            as notional,
    side,
    _source_file
from ranked
where copy_rank = 1
