{% test min_row_count(model, min_rows) %}

-- Fails with one row when `model` has fewer than `min_rows` rows. Catches a
-- table that has lost most of its contents (a raw table loaded empty, a
-- join or filter gone wrong). It cannot catch a double load: the grain
-- tests (unique_combination) do that.

with counted as (

    select count(*) as n_rows from {{ model }}

)

select n_rows, {{ min_rows }} as min_rows
from counted
where n_rows < {{ min_rows }}

{% endtest %}
