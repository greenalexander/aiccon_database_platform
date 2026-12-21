{% test recent_by_group(model, column_name, group_column, max_age_days, expected_groups=none) %}

-- Fails with one row for each group of `group_column` whose latest
-- `column_name` (a TIMESTAMP) is more than `max_age_days` days old. If
-- `expected_groups` is given, a listed group with no rows at all also
-- fails, with latest_at NULL. Usually configured with severity: warn.

with latest as (

    select
        cast({{ group_column }} as string) as group_value,
        max({{ column_name }})             as latest_at
    from {{ model }}
    group by 1

),

{% if expected_groups %}
expected as (

    select g as group_value
    from unnest([
        {%- for g in expected_groups %}
        '{{ g }}'{{ ',' if not loop.last }}
        {%- endfor %}
    ]) as g

),

checked as (

    select
        coalesce(e.group_value, l.group_value) as group_value,
        l.latest_at
    from expected as e
    full outer join latest as l
        on l.group_value = e.group_value

)
{% else %}
checked as (

    select * from latest

)
{% endif %}

select
    group_value,
    latest_at,
    timestamp_diff(current_timestamp(), latest_at, day) as age_days,
    {{ max_age_days }}                                  as max_age_days
from checked
where latest_at is null
   or latest_at < timestamp_sub(current_timestamp(), interval {{ max_age_days }} day)

{% endtest %}
