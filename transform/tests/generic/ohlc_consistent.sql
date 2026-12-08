{#- Custom generic test: a daily bar is internally consistent when
    low <= open, close, vwap <= high. Returns the offending rows. -#}
{% test ohlc_consistent(model, open='open', high='high', low='low', close='close', vwap='vwap') %}
select *
from {{ model }}
where {{ low }} > {{ high }}
   or {{ open }}  not between {{ low }} and {{ high }}
   or {{ close }} not between {{ low }} and {{ high }}
   or {{ vwap }}  not between {{ low }} - 1e-9 and {{ high }} + 1e-9
{% endtest %}
