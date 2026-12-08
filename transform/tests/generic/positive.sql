{#- Custom generic test: every value in the column is strictly greater than zero. -#}
{% test positive(model, column_name) %}
select *
from {{ model }}
where {{ column_name }} <= 0
{% endtest %}
