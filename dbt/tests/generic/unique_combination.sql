{% test unique_combination(model, columns) %}

-- Fails with one row for each combination of `columns` that occurs more
-- than once in `model`. NULLs group together in BigQuery's GROUP BY, so two
-- rows that both lack a breakdown count as the same value.

select
    {{ columns | join(', ') }},
    count(*) as n_rows
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1

{% endtest %}