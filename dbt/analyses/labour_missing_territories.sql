-- Crosswalk territories with no overall (gender T) figure in
-- mart_labour_rates_regional, by indicator.
--
-- A territory counts as missing in a year only if its indicator has at
-- least one figure at the same level that year, so NUTS3 is not reported
-- missing for NEET (never published below NUTS2) and NUTS2 is not
-- reported missing before 2018.
--
--   uv run dbt compile -s labour_missing_territories
-- then paste target/compiled/aiccon/analyses/labour_missing_territories.sql
-- into the BigQuery console.

with observed as (

    select
        indicator_code,
        year,
        coalesce(cast(nuts_level as string), 'aggregate') as level_key,
        nuts_code
    from {{ ref('mart_labour_rates_regional') }}
    where gender = 'T'

),

territories as (

    select
        nuts_code,
        nuts_name_it,
        coalesce(cast(nuts_level as string), 'aggregate') as level_key
    from {{ ref('dim_geography') }}
    where geo_source = 'nuts_istat'

),

expected as (

    select distinct
        o.indicator_code,
        o.year,
        t.level_key,
        t.nuts_code,
        t.nuts_name_it
    from (select distinct indicator_code, year, level_key from observed) as o
    inner join territories as t
        on t.level_key = o.level_key

)

select
    e.indicator_code,
    e.level_key,
    e.nuts_code,
    e.nuts_name_it,
    count(*)    as n_years_missing,
    min(e.year) as first_year_missing,
    max(e.year) as last_year_missing

from expected as e
left join observed as o
    on  o.indicator_code = e.indicator_code
    and o.year           = e.year
    and o.nuts_code      = e.nuts_code
where o.nuts_code is null
group by 1, 2, 3, 4
order by 1, 2, 3
