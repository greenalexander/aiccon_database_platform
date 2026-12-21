-- Parity between the old and new labour facts, for the switch-over
-- (decisions.md, 2026-11-16, "Switch-over: a parallel run with a parity
-- check"). Compares aiccon_data.fact_labour, built by build_db.py, with
-- fact_labour, built by dbt, by dataset, indicator, territory and period,
-- on row count and sum of values. Breakdowns are not part of the grouping,
-- so the code harmonisation does not affect the comparison.
--
-- Returns one row per group that differs: present on one side only, a
-- different row count, or sums that differ by more than floating-point
-- rounding (BigQuery does not fix the order in which it adds FLOAT64
-- values, so equal data can give sums that differ in the last digits).
--
-- Legacy keys are resolved through the legacy dimensions: geo_key to
-- nuts_code, indicator_key to indicator_code. dataset_code is on the fact
-- itself. The period is period_label, not time_key, which points at the
-- annual row even for monthly and quarterly data. Left joins, so a key
-- missing from a legacy dimension appears as a NULL code rather than a
-- lost row. Codes are trimmed as stg_labour trims them.
--
-- A warning, not an error: a difference is something to explain before
-- switch-over, not a reason to stop the build. Differing groups are stored
-- in <target schema>_dbt_test__audit.assert_fact_labour_matches_legacy.
-- Social economy is added at step 3 of the refactor, with
-- fact_social_economy, excluding the 813 lfsa_egan22d rows.

{{ config(severity='warn') }}

with legacy as (

    select
        nullif(trim(f.dataset_code), '')    as dataset_code,
        i.indicator_code,
        g.nuts_code,
        nullif(trim(f.period_label), '')    as period_code,
        count(*)                            as n_rows,
        sum(f.value)                        as sum_value

    from {{ source('legacy', 'fact_labour') }} as f
    left join {{ source('legacy', 'dim_indicator') }} as i
        on i.indicator_key = f.indicator_key
    left join {{ source('legacy', 'dim_geography') }} as g
        on g.geo_key = f.geo_key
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

    from {{ ref('fact_labour') }}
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
