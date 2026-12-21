-- Parity between the old and new social-economy facts, for the switch-over
-- (decisions.md, 2026-11-16, "Switch-over: a parallel run with a parity
-- check"). Compares aiccon_data.fact_social_economy, built by build_db.py,
-- with fact_social_economy, built by dbt, by dataset, indicator, territory
-- and year, on row count and sum of values. Same method and tolerance as
-- assert_fact_labour_matches_legacy.sql.
--
-- lfsa_egan22d is left out on the legacy side: dbt takes it from the
-- labour data only, because the social-economy merge drops its sex and
-- age (813 unidentifiable rows on 21 December 2026).
--
-- The legacy fact has no period label, so its period is the year of the
-- legacy dim_time row behind time_key. Every social-economy dataset is
-- annual, so the year identifies the period. Left joins, so a key missing
-- from a legacy dimension appears as a NULL code rather than a lost row.
--
-- A warning, not an error. Differing groups are stored in
-- <target schema>_dbt_test__audit.assert_fact_social_economy_matches_legacy.

{{ config(severity='warn') }}

with legacy as (

    select
        nullif(trim(f.dataset_code), '')    as dataset_code,
        i.indicator_code,
        g.nuts_code,
        cast(t.year as string)              as period_code,
        count(*)                            as n_rows,
        sum(f.value)                        as sum_value

    from {{ source('legacy', 'fact_social_economy') }} as f
    left join {{ source('legacy', 'dim_indicator') }} as i
        on i.indicator_key = f.indicator_key
    left join {{ source('legacy', 'dim_geography') }} as g
        on g.geo_key = f.geo_key
    left join {{ source('legacy', 'dim_time') }} as t
        on t.time_key = f.time_key
    where coalesce(trim(f.dataset_code), '') != 'lfsa_egan22d'
    group by 1, 2, 3, 4

),

-- Not called "new": NEW is a reserved word in BigQuery.
rebuilt as (

    select
        dataset_code,
        indicator_code,
        nuts_code,
        period_code,
        count(*)                            as n_rows,
        sum(value)                          as sum_value

    from {{ ref('fact_social_economy') }}
    group by 1, 2, 3, 4

),

compared as (

    select
        dataset_code,
        indicator_code,
        nuts_code,
        period_code,
        l.n_rows                            as legacy_rows,
        r.n_rows                            as new_rows,
        l.sum_value                         as legacy_sum,
        r.sum_value                         as new_sum

    from legacy as l
    full outer join rebuilt as r
        using (dataset_code, indicator_code, nuts_code, period_code)

)

select
    *,
    case
        when new_rows is null then 'missing_in_new'
        when legacy_rows is null then 'missing_in_legacy'
        when legacy_rows != new_rows then 'row_count'
        else 'sum'
    end as difference

from compared
where legacy_rows is null
   or new_rows is null
   or legacy_rows != new_rows
   or (legacy_sum is null) != (new_sum is null)
   or abs(legacy_sum - new_sum) > 1e-9 * greatest(abs(legacy_sum), abs(new_sum), 1)
