-- Local units in Italy by NACE division, at national, NUTS1 and NUTS2
-- level, from Eurostat sbs_r_nuts2021. One row per territory, year and
-- division: P85 (education), Q86 (health), Q87 (residential care), Q88
-- (social work without accommodation) and S96 (other personal services).
-- S94 (membership organisations) is not published in this dataset.
--
-- No total across the five divisions: their sum is not a standard
-- aggregate. Never sum across territorial levels (Italy, its NUTS1 areas
-- and its regions are all here). Other countries' national rows stay in
-- fact_social_economy.
-- Coverage (December 2026 build): 2021 to 2023.

with fact as (

    select * from {{ ref('fact_social_economy') }}
    where dataset_code = 'sbs_r_nuts2021'

)

select
    -- time
    t.year,

    -- geography
    f.nuts_code,
    g.nuts_level,
    g.nuts_name_it,
    g.nuts_name_en,
    g.region_code,
    g.region_name,
    g.macro_area,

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
where g.country_code = 'IT'
