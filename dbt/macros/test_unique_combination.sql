{% test unique_combination(model, columns) %}
-- Duplicate combinations of the given columns.
select {{ columns | join(', ') }}, count(*) as rows
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1
{% endtest %}
