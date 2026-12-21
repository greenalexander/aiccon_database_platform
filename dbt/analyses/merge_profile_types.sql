-- Merge fix (dbt refactor, step 6), profiling checkpoint. One row per
-- dataset, data type, measure and ISTAT unit attributes, with value ranges
-- and periods: the input for the seed that maps them to indicator and unit
-- (decision D1). Eurostat rows have the unit in measure; sbs_r_nuts2021 has
-- its indic_sbs in data_type.
--
-- From dbt/:
--   uv run dbt show -s merge_profile_types --limit 300 --output json

{% set domains = ['labour', 'social_economy'] %}

with rows_ as (

    {% for d in domains %}
    select
        '{{ d }}' as domain,
        source_id, dataset_code, data_type, measure, unit_meas, unit_mult,
        period_label, value
    from {{ source('raw', 'raw_' ~ d) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

)

select
    domain,
    source_id                                                       as provider,
    dataset_code,
    data_type,
    measure,
    unit_meas,
    unit_mult,
    count(*)                                                        as n_rows,
    min(period_label)                                               as first_period,
    max(period_label)                                               as last_period,
    min(value)                                                      as min_value,
    max(value)                                                      as max_value,
    round(avg(value), 3)                                            as mean_value

from rows_
group by domain, provider, dataset_code, data_type, measure, unit_meas, unit_mult
order by domain, provider, dataset_code, data_type, measure
