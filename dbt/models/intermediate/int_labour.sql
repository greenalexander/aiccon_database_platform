-- In-scope labour observations with indicator and unit, harmonised
-- breakdown codes and flags, one edition per observation.
--
-- Indicator and unit come from the indicator_map seed, matched on
-- provider, dataset, data type and measure (decision D1: the indicator is
-- the concept, the unit is the measure). Blank seed cells load as NULL and
-- a dataset without a data type or measure has NULL there too, so both
-- sides are compared through coalesce(x, ''): BigQuery's outer joins need
-- an equality, and NULL = NULL is not true.
--
-- Editions: FORZLVMENS1_1 publishes a full monthly series in every release,
-- and processing keeps them all. The latest edition of each observation is
-- kept here, by the date parsed in stg_labour.
--
-- For each breakdown: <name>_source keeps the code as the source wrote it,
-- <name> is the harmonised code from breakdown_codes, and is_total_<name>
-- says whether the row is that breakdown's total. A NULL source code means
-- the dataset has no such breakdown, which counts as a total. The three
-- NEET breakdowns (labprof_status_a, euro_labour_status,
-- role_in_household) are always at their totals: only their is_total
-- flags are kept, tested [true], and they go no further.
--
-- is_headline marks the one row per dataset, territory and period that a
-- headline figure should use: every breakdown at its total and the age band
-- declared for the indicator in indicators.csv.
--
-- The *_in_seed, *_in_calendar and *_agrees flags are tested here, in a
-- view, so that a failure stops fact_labour from being rebuilt and the
-- table keeps its last good contents. A test on fact_labour itself would
-- run only after the table had already been replaced.

{% set breakdowns = ['gender', 'age_group', 'education', 'citizenship',
                     'adjustment', 'unemployment_duration'] %}
{% set constants = ['labprof_status_a', 'euro_labour_status',
                    'role_in_household'] %}

with staged as (

    select * from {{ ref('stg_labour') }}
    where out_of_scope_reason is null
    -- Latest edition per observation. Only FORZLVMENS1_1 has editions;
    -- elsewhere edition is NULL and each partition holds one row, because
    -- processing fails when two rows of a dataset share every dimension.
    -- QUALIFY filters on a window function, as WHERE filters on a column.
    qualify row_number() over (
        partition by dataset_code, period_label, frequency,
                     territory_source_code, data_type, measure, adjustment,
                     nace_code, gender, age_group, education, citizenship,
                     unemployment_duration, labprof_status_a,
                     euro_labour_status, role_in_household
        order by edition_date desc
    ) = 1

),

statuses as (

    {{ status_checks('staged') }}

),

codes as (

    select * from {{ ref('breakdown_codes') }}

),

joined as (

    select
        s.provider,
        s.dataset_code,
        s.data_type,
        s.measure,
        map.indicator_code,
        map.unit,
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
        {% for b in constants %}
        coalesce({{ b }}_map.is_total, s.{{ b }} is null) as is_total_{{ b }},
        {% endfor %}
        (s.nace_code is null or s.nace_code = 'TOTAL')  as is_total_nace,
        ind.headline_age_group,
        map.indicator_code is not null                  as indicator_in_seed,
        -- the unit multiplier ISTAT declares must be the one the seed
        -- expects (3 = thousands); NULL on both sides agrees
        coalesce(s.unit_mult, '') = coalesce(map.istat_unit_mult, '')
                                                        as unit_mult_agrees,
        coalesce(st.status_in_seed, s.status is null)   as status_in_seed,
        cal.period_code is not null                     as period_in_calendar,
        src.dataset_code is not null                    as source_in_seed,
        (s.nace_code is null or nace.nace_code is not null) as nace_in_seed,
        -- Italian codes must be in the crosswalk, others in the countries
        -- seed; dim_geography is built from those two and nothing else.
        if(starts_with(s.nuts_code, 'IT'),
           xw.nuts_code is not null,
           ctry.country_code is not null)               as territory_in_seed,
        s.value,
        s.status,
        s.edition,
        s.edition_date,
        s.extracted_at

    from staged as s
    left join {{ ref('indicator_map') }} as map
        on  map.provider     = s.provider
        and map.dataset_code = s.dataset_code
        and coalesce(map.data_type, '') = coalesce(s.data_type, '')
        and coalesce(map.measure, '')   = coalesce(s.measure, '')
    {% for b in breakdowns + constants %}
    left join codes as {{ b }}_map
        on  {{ b }}_map.breakdown   = '{{ b }}'
        and {{ b }}_map.provider    = s.provider
        and {{ b }}_map.source_code = s.{{ b }}
    {% endfor %}
    left join statuses as st
        on  st.provider = s.provider
        and st.status   = s.status
    left join {{ ref('indicators') }} as ind
        on ind.indicator_code = map.indicator_code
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
