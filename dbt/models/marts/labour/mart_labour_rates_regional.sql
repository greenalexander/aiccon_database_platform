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
-- One dataset per indicator (decision P1): TAXOCCU1_5, TAXDISOCCU1_8,
-- TAXINATT1_5 and NEET1_11, the datasets with every territory. Since the
-- merge fix the facts also hold TAXDISOCCU1_5 and 1_6 (unemployment by
-- detailed age and by education, NUTS2) and NEET1_9 (by citizenship),
-- which publish the same totals in the cells they share with these; they
-- are left out so that each territory, year, indicator and gender has one
-- row.
--
-- Built on mart_labour rather than fact_labour so the dimension joins are
-- written once.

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

    -- measure and its status (legend in the status_flags seed)
    l.value,
    l.unit,
    l.status,

    -- source and provenance
    l.dataset_code,
    l.source_name,
    l.extracted_at

from labour as l
inner join indicators as i
    on i.indicator_code = l.indicator_code
where l.provider = 'istat'
  and l.dataset_code in ('150_915_DF_DCCV_TAXOCCU1_5',
                         '151_914_DF_DCCV_TAXDISOCCU1_8',
                         '152_913_DF_DCCV_TAXINATT1_5',
                         '172_931_DF_DCCV_NEET1_11')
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
