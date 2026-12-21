-- ISTAT annual headline rates for Italy at every territorial level:
-- employment, unemployment, inactivity and NEET. One row per territory,
-- year, indicator and gender (T, M, F).
--
-- "Headline" here means every breakdown at its total except gender, and
-- the indicator's headline age band from indicators.csv. Gender is kept so
-- that maps can show male and female rates; filter gender = 'T' for the
-- overall figure. Rates are never summed or averaged across rows.
--
-- Coverage (December 2026 build): 2015 to 2017 have Italy, three NUTS1
-- areas and two aggregates only; NUTS2 and NUTS3 start in 2018. NEET stops
-- at NUTS2. The ';' aggregates (Nord, Mezzogiorno, Trentino-Alto Adige)
-- have nuts_level NULL, so a filter on nuts_level leaves them out.
--
-- Built on mart_labour rather than fact_labour so the dimension joins are
-- written once. The grain test fails if a second ISTAT dataset ever starts
-- supplying the same indicator.

with labour as (

    select * from {{ ref('mart_labour') }}

),

indicators as (

    select indicator_code, headline_age_group from {{ ref('dim_indicator') }}

)

select
    -- time
    l.year,

    -- geography
    l.nuts_code,
    l.nuts_level,
    l.nuts_name_it,
    l.nuts_name_en,
    l.region_code,
    l.region_name,
    l.macro_area,
    l.is_aggregate,

    -- indicator
    l.indicator_code,
    l.indicator_label_it,
    l.indicator_label_en,

    -- breakdowns that vary or describe the figure
    l.gender,
    l.gender_label_it,
    l.gender_label_en,
    l.age_group,
    l.age_group_label_it,
    l.age_group_label_en,

    -- measure
    l.value,
    l.unit,

    -- source and provenance
    l.dataset_code,
    l.source_name,
    l.extracted_at

from labour as l
inner join indicators as i
    on i.indicator_code = l.indicator_code
where l.provider = 'istat'
  and l.country_code = 'IT'
  and l.frequency = 'A'
  and l.indicator_code in ('employment_rate', 'unemployment_rate',
                           'inactivity_rate', 'neet_rate')
  and l.is_total_education
  and l.is_total_citizenship
  and l.is_total_adjustment
  and l.is_total_unemployment_duration
  and l.is_total_nace
  and l.age_group = i.headline_age_group
