-- Profiling for the social-economy parity test (dbt refactor, step 3).
-- One row per dataset: rows in raw_social_economy, rows inside the
-- geography filter, and rows, years, territories and unresolved keys in
-- aiccon_data.fact_social_economy, built by build_db.py from the same
-- processed file. The legacy fact has no period label: its period is the
-- year of dim_time behind time_key.
--
-- Reads aiccon_data through the legacy source, so it is deleted with that
-- source at switch-over.
--
-- From dbt/:
--   uv run dbt show -s se_profile_legacy --limit 500 --output json

with raw as (

    select
        dataset_code,
        nullif(trim(nuts_code), '')                     as nuts_code,
        time,
        value
    from {{ source('raw', 'raw_social_economy') }}

),

raw_by_dataset as (

    select
        dataset_code,
        count(*)                                        as raw_rows,
        countif(in_scope)                               as raw_in_scope_rows,
        countif(in_scope and time is null)              as raw_in_scope_null_time,
        count(distinct if(in_scope, nuts_code, null))   as raw_territories,
        sum(if(in_scope, value, null))                  as raw_in_scope_sum
    from (
        select
            *,
            nuts_code is not null
            and not regexp_contains(nuts_code, r'^[A-Z]{2}Z+$')
            and (starts_with(nuts_code, 'IT') or length(nuts_code) = 2) as in_scope
        from raw
    )
    group by dataset_code

),

legacy_by_dataset as (

    select
        nullif(trim(f.dataset_code), '')                as dataset_code,
        count(*)                                        as legacy_rows,
        countif(t.year is null)                         as legacy_no_year,
        countif(g.nuts_code is null)                    as legacy_no_territory,
        countif(i.indicator_code is null)               as legacy_no_indicator,
        string_agg(distinct cast(t.year as string), ',' order by cast(t.year as string)) as legacy_years,
        count(distinct g.nuts_code)                     as legacy_territories,
        sum(f.value)                                    as legacy_sum
    from {{ source('legacy', 'fact_social_economy') }} as f
    left join {{ source('legacy', 'dim_time') }} as t
        on t.time_key = f.time_key
    left join {{ source('legacy', 'dim_geography') }} as g
        on g.geo_key = f.geo_key
    left join {{ source('legacy', 'dim_indicator') }} as i
        on i.indicator_key = f.indicator_key
    group by 1

)

select
    dataset_code,
    r.raw_rows,
    r.raw_in_scope_rows,
    r.raw_in_scope_null_time,
    l.legacy_rows,
    r.raw_in_scope_rows - l.legacy_rows                 as in_scope_minus_legacy,
    r.raw_territories,
    l.legacy_territories,
    l.legacy_years,
    l.legacy_no_year,
    l.legacy_no_territory,
    l.legacy_no_indicator,
    r.raw_in_scope_sum,
    l.legacy_sum

from raw_by_dataset as r
full outer join legacy_by_dataset as l
    using (dataset_code)
order by dataset_code
