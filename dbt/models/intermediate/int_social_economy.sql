-- In-scope social-economy observations with harmonised breakdown codes and
-- flags, built as int_labour is.
--
-- Left out besides the out-of-scope territories: lfsa_egan22d. The
-- social-economy merge drops its sex and age, so its rows cannot be
-- identified, and the dataset is taken from the labour data only
-- (decisions.md, 2026-11-16).
--
-- Gender, age and education are shared with labour and harmonised through
-- breakdown_codes: <name> is the harmonised code, <name>_source the code as
-- ISTAT wrote it, is_total_<name> whether the row is the total. The other
-- breakdowns belong to the ISTAT volunteering surveys and are carried as
-- ISTAT writes them, without totals: those datasets are affected by the
-- merge issue (decisions.md, 2026-11-02), and what their codes mean will be
-- settled when the merge is fixed. No mart uses them yet.
--
-- The *_in_seed and *_in_calendar flags are tested here, in a view, so
-- that a failure stops fact_social_economy from being rebuilt.

{% set harmonised = ['gender', 'age_group', 'education'] %}
{% set survey = ['volunteering_form', 'activity_type', 'years_active',
                 'labour_status', 'household_size', 'econ_resources',
                 'org_sector', 'org_type', 'motivation', 'personal_impact',
                 'multi_membership'] %}

with staged as (

    select * from {{ ref('stg_social_economy') }}
    where out_of_scope_reason is null
      and dataset_code != 'lfsa_egan22d'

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
        {% for b in harmonised %}
        {{ b }}_map.code                                as {{ b }},
        s.{{ b }}                                       as {{ b }}_source,
        coalesce({{ b }}_map.is_total, s.{{ b }} is null) as is_total_{{ b }},
        {% endfor %}
        (s.nace_code is null or s.nace_code = 'TOTAL')  as is_total_nace,
        {% for b in survey %}
        s.{{ b }},
        {% endfor %}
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
    {% for b in harmonised %}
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

select * from joined
