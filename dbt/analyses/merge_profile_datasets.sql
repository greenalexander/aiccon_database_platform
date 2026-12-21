-- Merge fix (dbt refactor, step 6), profiling checkpoint. One row per domain
-- and dataset: the new lossless raw tables (dev_raw, written by a local run
-- with AICCON_RAW_DATASET=dev_raw) beside production's raw tables
-- (aiccon_raw, written by the old processing). Periods, territories, flags.
--
-- From dbt/ (dev target, so the source reads dev_raw):
--   uv run dbt show -s merge_profile_datasets --limit 100 --output json

{% set domains = ['labour', 'social_economy'] %}

with new_rows as (

    {% for d in domains %}
    select
        '{{ d }}' as domain,
        dataset_code, period_label, frequency, territory_source_code,
        nuts_code, geo_unmatched, data_type, measure, value, obs_status
    from {{ source('raw', 'raw_' ~ d) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

new_summary as (

    select
        domain,
        dataset_code,
        count(*)                                                    as n_rows,
        count(distinct period_label)                                as n_periods,
        min(period_label)                                           as first_period,
        max(period_label)                                           as last_period,
        string_agg(distinct frequency order by frequency)           as frequencies,
        count(distinct territory_source_code)                       as n_territory_codes,
        countif(nuts_code is null)                                  as n_no_nuts_code,
        countif(geo_unmatched)                                      as n_geo_unmatched,
        count(distinct data_type)                                   as n_data_types,
        count(distinct measure)                                     as n_measures,
        countif(obs_status is not null)                             as n_flagged,
        countif(value < 0)                                          as n_negative
    from new_rows
    group by domain, dataset_code

),

old_summary as (

    {% for d in domains %}
    select '{{ d }}' as domain, dataset_code, count(*) as n_rows_old
    from aiccon_raw.raw_{{ d }}
    group by dataset_code
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

)

select
    coalesce(n.domain, o.domain)                                    as domain,
    coalesce(n.dataset_code, o.dataset_code)                        as dataset_code,
    o.n_rows_old,
    n.* except (domain, dataset_code)

from new_summary as n
full outer join old_summary as o
    on n.domain = o.domain and n.dataset_code = o.dataset_code
order by domain, dataset_code
