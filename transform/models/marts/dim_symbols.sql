select
    symbol,
    company_name,
    sector
from {{ ref('symbols') }}
