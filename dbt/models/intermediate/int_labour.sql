-- In-scope labour observations with harmonised breakdown codes and flags.
--
-- For each breakdown: <name>_source keeps the code as the source wrote it,
-- <name> is the harmonised code from breakdown_codes, and is_total_<name>
-- says whether the row is that breakdown's total. A NULL source code means
-- the dataset has no such breakdown, which counts as a total.
--
-- is_headline marks the one row per dataset, territory and period that a
-- headline figure should use: every breakdown at its total and the age band
-- declared for the indicator in indicators.csv.
--
-- The *_in_seed and *_in_calendar flags record whether a code was found in
-- its reference table. They are tested here, in a view, so that a failure
-- stops fact_labour from being rebuilt and the table keeps its last good
-- contents. A test on fact_labour itself would run only after the table had
-- already been replaced.

{% set breakdowns = ['gender', 'age_group', 'education', 'citizenship',
                     'adjustment', 'unemployment_duration'] %}

with staged as (

    select * from {{ ref('stg_labour') }}
    where out_of_scope_reason is null

),

codes as (

    select * from {{ ref('breakdown_codes') }}

),

joined as (

    select
        s.provider,
        s.dataset_code,
        s.indicator_code,
        s.unit,
        s.frequency,
        s.period_label                                  as period_code,
        s.year,
        s.nuts_code,
        s.nace_code,
        {% for b in breakdowns %}
        {{ b }}_map.code                                as {{ b }},
        s.{{ b }}                                       as {{ b }}_source,
        coalesce({{ b }}_map.is_total, s.{{ b }} is null) as is_total_{{ b }},
        {% endfor %}
        (s.nace_code is null or s.nace_code = 'TOTAL')  as is_total_nace,
        ind.headline_age_group,
        ind.indicator_code is not null                  as indicator_in_seed,
        cal.period_code is not null                     as period_in_calendar,
        src.dataset_code is not null                    as source_in_seed,
        (s.nace_code is null or nace.nace_code is not null) as nace_in_seed,
        -- Italian codes must be in the crosswalk, others in the countries
        -- seed; dim_geography is built from those two and nothing else.
        if(starts_with(s.nuts_code, 'IT'),
           xw.nuts_code is not null,
           ctry.country_code is not null)               as territory_in_seed,
        s.value,
        s.extracted_at

    from staged as s
    {% for b in breakdowns %}
    left join codes as {{ b }}_map
        on  {{ b }}_map.breakdown   = '{{ b }}'
        and {{ b }}_map.provider    = s.provider
        and {{ b }}_map.source_code = s.{{ b }}
    {% endfor %}
    left join {{ ref('indicators') }} as ind
        on ind.indicator_code = s.indicator_code
    left join {{ ref('dim_time') }} as cal
        on  cal.period_code = s.period_label
        and cal.frequency   = s.frequency
    left join {{ ref('stg_domain_sources') }} as src
        on  src.dataset_code = s.dataset_code
        and src.provider     = s.provider
    left join {{ ref('nace_labels') }} as nace
        on nace.nace_code = s.nace_code
    left join {{ ref('stg_nuts_istat') }} as xw
        on xw.nuts_code = s.nuts_code
    left join {{ ref('countries') }} as ctry
        on ctry.country_code = s.nuts_code

)

select
    *,
    (
        is_total_gender
        and is_total_education
        and is_total_citizenship
        and is_total_adjustment
        and is_total_unemployment_duration
        and is_total_nace
        and coalesce(age_group = headline_age_group, false)
    ) as is_headline

from joined