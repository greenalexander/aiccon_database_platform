-- Coverage of ISTAT annual headline figures for Italy, by indicator,
-- dataset and year: how many territories have a figure at each level.
--
-- An analysis is compiled by dbt (so ref() works) but never built. Run
--   uv run dbt compile -s labour_coverage_regional
-- and paste target/compiled/aiccon/analyses/labour_coverage_regional.sql
-- into the BigQuery console.
--
-- The filter is the one mart_labour_rates_regional will use: every
-- breakdown at its total except gender, and the indicator's headline age
-- band. The crosswalk has 1 national, 5 NUTS1, 21 NUTS2 and 107 NUTS3
-- codes, plus 3 aggregates written with ';' (nuts_level NULL).
-- Two rows for one indicator and year mean two datasets supply it.

with base as (

    select
        m.*
    from {{ ref('mart_labour') }} as m
    inner join {{ ref('dim_indicator') }} as ind
        on ind.indicator_code = m.indicator_code
    where m.provider = 'istat'
      and m.country_code = 'IT'
      and m.frequency = 'A'
      and m.indicator_code in ('employment_rate', 'unemployment_rate',
                               'inactivity_rate', 'neet_rate')
      and m.is_total_education
      and m.is_total_citizenship
      and m.is_total_adjustment
      and m.is_total_unemployment_duration
      and m.is_total_nace
      and m.age_group = ind.headline_age_group

)

select
    indicator_code,
    dataset_code,
    year,
    count(distinct if(gender = 'T' and nuts_level = 0, nuts_code, null)) as n_national,
    count(distinct if(gender = 'T' and nuts_level = 1, nuts_code, null)) as n_nuts1,
    count(distinct if(gender = 'T' and nuts_level = 2, nuts_code, null)) as n_nuts2,
    count(distinct if(gender = 'T' and nuts_level = 3, nuts_code, null)) as n_nuts3,
    count(distinct if(gender = 'T' and is_aggregate, nuts_code, null))   as n_aggregate,
    count(distinct if(gender = 'F', nuts_code, null))                    as n_with_female,
    count(distinct if(gender = 'M', nuts_code, null))                    as n_with_male

from base
group by indicator_code, dataset_code, year
order by indicator_code, dataset_code, year
