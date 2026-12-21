{% test contains_values(model, column_name, values) %}

-- Fails with one row for each of `values` that never occurs in
-- `column_name`. The reverse of accepted_values: that test says nothing
-- outside the list may appear; this one says everything in the list must.
-- Compared as strings.

with expected as (

    select v as expected_value
    from unnest([
        {%- for v in values %}
        '{{ v }}'{{ ',' if not loop.last }}
        {%- endfor %}
    ]) as v

),

present as (

    select distinct cast({{ column_name }} as string) as present_value
    from {{ model }}

)

select e.expected_value
from expected as e
left join present as p
    on p.present_value = e.expected_value
where p.present_value is null

{% endtest %}
