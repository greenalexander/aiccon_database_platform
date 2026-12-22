-- Employment in NACE O-U (public administration, education, health and
-- other services) by country and year, from Eurostat nama_10r_3empers, in
-- thousands of persons. One row per country and year, Italy included and
-- taken from Eurostat like every other country, so that all figures share
-- one source and release (decisions.md, 2026-11-16).
--
-- National figures only. Italy's regional rows from the same dataset stay
-- in fact_social_economy. O-U is the most detailed activity the dataset
-- gives at regional level; it covers public administration as well as the
-- social economy, so it is context, not a measure of the social economy.
-- Coverage (December 2026 build): 2021 to 2024, not every country in every
-- year. No EU total: the countries present differ by year.

with fact as (

    select * from {{ ref('fact_social_economy') }}
    where dataset_code = 'nama_10r_3empers'

)

select
    -- time
    t.year,

    -- geography
    g.country_code,
    g.nuts_name_it                  as country_name_it,
    g.nuts_name_en                  as country_name_en,
    g.is_eu27,

    -- economic activity
    f.nace_code,
    nace.label_it                   as nace_label_it,
    nace.label_en                   as nace_label_en,

    -- indicator, measure and its status (legend in the status_flags seed)
    f.indicator_code,
    ind.label_it                    as indicator_label_it,
    ind.label_en                    as indicator_label_en,
    f.value,
    f.unit,
    f.status,

    -- source and provenance
    f.dataset_code,
    src.source_name,
    f.extracted_at

from fact as f
left join {{ ref('dim_time') }} as t
    on t.period_code = f.period_code
left join {{ ref('dim_geography') }} as g
    on g.nuts_code = f.nuts_code
left join {{ ref('nace_labels') }} as nace
    on nace.nace_code = f.nace_code
left join {{ ref('dim_indicator') }} as ind
    on ind.indicator_code = f.indicator_code
left join {{ ref('dim_source') }} as src
    on src.dataset_code = f.dataset_code
where g.nuts_level = 0
