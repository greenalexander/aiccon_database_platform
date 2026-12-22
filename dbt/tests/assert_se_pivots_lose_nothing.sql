-- The volunteering and association marts turn rows of fact_social_economy
-- into columns. This test turns them back into rows and compares them with
-- the fact, by dataset, period, indicator and unit: number of values, their
-- sum and number of statuses. Fails with one row per group that differs.
--
-- It catches a unit or indicator with no column in the mart (for example a
-- new row in indicator_map), two values falling on one key because a
-- breakdown the mart does not carry has started to vary, and a value under
-- the wrong column. The list of columns is written out here on purpose: a
-- list shared with the marts would repeat their mistakes.
--
-- Sums may differ by 1e-9 of the larger: BigQuery does not fix the order in
-- which it adds FLOAT64 values.

{% set volunteering = [
    ('volunteers',      'thousands_persons',            'volunteers_thousands'),
    ('volunteers',      'percentage',                   'volunteers_rate_pct'),
    ('volunteers',      'percentage_of_volunteers',     'volunteers_share_pct'),
    ('volunteer_hours', 'thousands_hours_4w',           'hours_total_thousands_4w'),
    ('volunteer_hours', 'hours_per_volunteer_4w',       'hours_average_4w'),
    ('org_volunteers',  'thousands_persons',            'org_volunteers_thousands'),
    ('org_volunteers',  'percentage_of_org_volunteers', 'org_volunteers_share_pct'),
] %}
{% set association = [
    ('per_100_persons',   'persons_per_100'),
    ('thousands_persons', 'persons_thousands'),
] %}

with mart_rows as (

    {% for indicator, unit, column in volunteering %}
    select
        dataset_code,
        cast(year as string)            as period_code,
        '{{ indicator }}'               as indicator_code,
        '{{ unit }}'                    as unit,
        {{ column }}                    as value,
        {{ column }}_status             as status
    from {{ ref('mart_se_volunteering') }}
    where {{ column }} is not null or {{ column }}_status is not null
    union all
    {% endfor %}
    {% for unit, column in association %}
    select
        dataset_code,
        cast(year as string)            as period_code,
        indicator_code,
        '{{ unit }}'                    as unit,
        {{ column }}                    as value,
        {{ column }}_status             as status
    from {{ ref('mart_se_association') }}
    where {{ column }} is not null or {{ column }}_status is not null
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

mart_groups as (

    select
        dataset_code, period_code, indicator_code, unit,
        count(value)                    as n_values,
        sum(value)                      as sum_values,
        count(status)                   as n_statuses
    from mart_rows
    group by dataset_code, period_code, indicator_code, unit

),

fact_groups as (

    -- every ISTAT row of the fact belongs to one of the two marts
    select
        dataset_code, period_code, indicator_code, unit,
        count(value)                    as n_values,
        sum(value)                      as sum_values,
        count(status)                   as n_statuses
    from {{ ref('fact_social_economy') }}
    where provider = 'istat'
    group by dataset_code, period_code, indicator_code, unit

)

select
    coalesce(f.dataset_code, m.dataset_code)        as dataset_code,
    coalesce(f.period_code, m.period_code)          as period_code,
    coalesce(f.indicator_code, m.indicator_code)    as indicator_code,
    coalesce(f.unit, m.unit)                        as unit,
    f.n_values                                      as n_values_fact,
    m.n_values                                      as n_values_mart,
    f.sum_values                                    as sum_values_fact,
    m.sum_values                                    as sum_values_mart,
    f.n_statuses                                    as n_statuses_fact,
    m.n_statuses                                    as n_statuses_mart

from fact_groups as f
full outer join mart_groups as m
    on  m.dataset_code   = f.dataset_code
    and m.period_code    = f.period_code
    and m.indicator_code = f.indicator_code
    and m.unit           = f.unit
where f.dataset_code is null
   or m.dataset_code is null
   or f.n_values   != m.n_values
   or f.n_statuses != m.n_statuses
   or abs(f.sum_values - m.sum_values)
        > 1e-9 * greatest(abs(f.sum_values), abs(m.sum_values))
