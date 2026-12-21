-- Fails with one row for each ISTAT annual headline indicator and year,
-- from 2018, that does not have exactly 105 Italian provinces (NUTS3).
--
-- 105, not the crosswalk's 107: ISTAT publishes Bolzano (ITH10) and Trento
-- (ITH20) only as autonomous provinces at NUTS2 (ITH1, ITH2), so those two
-- NUTS3 codes never carry data. This supersedes the 2026-10-26 "known
-- NUTS3 gap" decision. Provincial data start in 2018; NEET (NEET1_11)
-- stops at NUTS2 and is left out.
--
-- Every indicator is checked against every year that any of them has, so
-- an indicator missing a whole year fails with n_nuts3 = 0.
--
-- On int_labour, a view, so a failure stops fact_labour and the marts from
-- being rebuilt. NUTS level is read from the length of the code (two
-- letters for the country, one character per level) rather than joined
-- from stg_nuts_istat, so that the test has a single parent.

with headline as (

    select indicator_code, year, nuts_code
    from {{ ref('int_labour') }}
    where provider = 'istat'
      and frequency = 'A'
      and is_headline
      and starts_with(nuts_code, 'IT')
      and indicator_code in ('employment_rate', 'unemployment_rate',
                             'inactivity_rate')
      and year >= 2018

),

expected as (

    select indicator_code, year
    from unnest(['employment_rate', 'unemployment_rate',
                 'inactivity_rate']) as indicator_code
    cross join (select distinct year from headline) as years

),

counted as (

    select
        indicator_code,
        year,
        count(distinct if(length(nuts_code) = 5, nuts_code, null)) as n_nuts3
    from headline
    group by indicator_code, year

)

select
    e.indicator_code,
    e.year,
    coalesce(c.n_nuts3, 0) as n_nuts3
from expected as e
left join counted as c
    using (indicator_code, year)
where coalesce(c.n_nuts3, 0) != 105
