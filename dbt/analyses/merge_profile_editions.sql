-- Merge fix (dbt refactor, step 6), profiling checkpoint. The editions of
-- FORZLVMENS1_1 (labour force, monthly), which processing now keeps. Edition
-- codes such as 2026M1G30 (year, month, day) do not sort by date as text
-- (2026M12G2 sorts before 2026M1G30), so each is parsed here. For each
-- edition: its date, rows, the periods it covers, and in how many periods it
-- is the latest edition (what int_labour will keep).
--
-- From dbt/:
--   uv run dbt show -s merge_profile_editions --limit 100 --output json

with rows_ as (

    select
        edition,
        period_label,
        safe.date(
            safe_cast(regexp_extract(edition, r'^(\d{4})M') as int64),
            safe_cast(regexp_extract(edition, r'M(\d{1,2})G') as int64),
            safe_cast(regexp_extract(edition, r'G(\d{1,2})$') as int64)
        )                                                               as edition_date
    from {{ source('raw', 'raw_labour') }}
    where dataset_code = '150_873_DF_DCCV_FORZLVMENS1_1'

),

latest as (

    select period_label, max(edition_date) as latest_date
    from rows_
    group by period_label

)

select
    r.edition,
    r.edition_date,
    count(*)                                                            as n_rows,
    min(r.period_label)                                                 as first_period,
    max(r.period_label)                                                 as last_period,
    count(distinct r.period_label)                                      as n_periods,
    count(distinct if(r.edition_date = l.latest_date, r.period_label, null)) as n_periods_latest

from rows_ as r
join latest as l using (period_label)
group by r.edition, r.edition_date
order by r.edition_date nulls first, r.edition
