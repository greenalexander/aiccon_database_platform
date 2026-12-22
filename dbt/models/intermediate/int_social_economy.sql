-- In-scope social-economy observations with indicator and unit, harmonised
-- breakdown codes and flags, built as int_labour is.
--
-- Indicator and unit come from the indicator_map seed, matched on
-- provider, dataset, data type and measure through coalesce(x, '') (see
-- int_labour). In VOLON1_2 and VOLON1_3 the base of the percentage changes
-- within the dataset: the row where the dataset's own breakdown is at its
-- total is the volunteering rate in the population, every other row is a
-- share of volunteers. The seed names that breakdown (category_breakdown)
-- and the unit of its other rows (category_unit). A breakdown name the
-- CASE below does not know gives a NULL unit, which fails the build
-- (not_null and the bounds test) instead of slipping through.
--
-- Every breakdown is harmonised through breakdown_codes: <name> is the
-- harmonised code, <name>_source the code as the source wrote it,
-- is_total_<name> whether the row is the total. Gender, age and education
-- are shared with labour; the ISTAT survey breakdowns keep ISTAT's codes
-- except totals, which become TOTAL. A NULL source code counts as a total:
-- the dataset has no such breakdown (municipality type has no total code,
-- so its total is the row without a type). wstatus (Eurostat
-- nama_10r_3empers) is always EMP: tested here, not carried further.
--
-- The *_in_seed, *_in_calendar and *_agrees flags are tested here, in a
-- view, so that a failure stops fact_social_economy from being rebuilt.

{% set breakdowns = ['gender', 'age_group', 'education',
                     'volunteering_form', 'activity_type', 'years_active',
                     'labour_status', 'labour_status_b', 'household_size',
                     'econ_resources', 'municipality_type',
                     'multi_membership', 'org_sector', 'org_type',
                     'motivation', 'personal_impact'] %}
{% set survey = breakdowns[3:] %}

with staged as (

    select * from {{ ref('stg_social_economy') }}
    where out_of_scope_reason is null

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
        map.unit                                        as base_unit,
        map.category_breakdown,
        map.category_unit,
        s.frequency,
        s.period_label                                  as period_code,
        s.year,
        s.nuts_code,
        s.nace_code,
        s.wstatus,
        {% for b in breakdowns %}
        {{ b }}_map.code                                as {{ b }},
        s.{{ b }}                                       as {{ b }}_source,
        coalesce({{ b }}_map.is_total, s.{{ b }} is null) as is_total_{{ b }},
        {% endfor %}
        (s.nace_code is null or s.nace_code = 'TOTAL')  as is_total_nace,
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
        s.extracted_at

    from staged as s
    left join {{ ref('indicator_map') }} as map
        on  map.provider     = s.provider
        and map.dataset_code = s.dataset_code
        and coalesce(map.data_type, '') = coalesce(s.data_type, '')
        and coalesce(map.measure, '')   = coalesce(s.measure, '')
    {% for b in breakdowns %}
    left join codes as {{ b }}_map
        on  {{ b }}_map.breakdown   = '{{ b }}'
        and {{ b }}_map.provider    = s.provider
        and {{ b }}_map.source_code = s.{{ b }}
    {% endfor %}
    left join statuses as st
        on  st.provider = s.provider
        and st.status   = s.status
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
    * except (base_unit, category_breakdown, category_unit),
    case
        {% for b in survey %}
        when category_breakdown = '{{ b }}'
            then if(is_total_{{ b }}, base_unit, category_unit)
        {% endfor %}
        when category_breakdown is not null
            then cast(null as string)
        else base_unit
    end as unit

from joined
