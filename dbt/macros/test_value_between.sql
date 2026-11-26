{% test value_between(model, column_name, min_value, max_value) %}
-- Rows whose value falls outside [min_value, max_value] (nulls are checked by not_null).
select {{ column_name }}
from {{ model }}
where {{ column_name }} < {{ min_value }} or {{ column_name }} > {{ max_value }}
{% endtest %}
