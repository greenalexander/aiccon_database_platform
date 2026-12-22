-- Merge fix (dbt refactor, step 6), profiling checkpoint. Every breakdown
-- code in the new raw tables by domain, provider and breakdown, with the
-- datasets that use it and whether breakdown_codes already has it (on
-- breakdown, provider and source code). Codes not in the seed are what the
-- seed needs before the build; ISTAT gender now arrives as 1/2/9. NACE codes
-- are checked against nace_labels by int_labour, so they are left out.
--
-- From dbt/ (the seed must exist in dev_staging, as after any dev build):
--   uv run dbt show -s merge_profile_breakdowns --limit 1000 --output json

{% set breakdowns = {
    'labour': ['gender', 'age_group', 'education', 'citizenship', 'adjustment',
               'unemployment_duration', 'labprof_status_a', 'euro_labour_status',
               'role_in_household'],
    'social_economy': ['gender', 'age_group', 'education', 'labour_status',
                       'labour_status_b', 'volunteering_form', 'activity_type',
                       'years_active', 'household_size', 'econ_resources',
                       'municipality_type', 'multi_membership', 'org_sector',
                       'org_type', 'motivation', 'personal_impact', 'wstatus'],
} %}

with long as (

    {% for domain, columns in breakdowns.items() %}
    {% set outer_last = loop.last %}
    {% for b in columns %}
    select
        '{{ domain }}'                                  as domain,
        source_id                                       as provider,
        '{{ b }}'                                       as breakdown,
        dataset_code,
        {{ b }}                                         as code
    from {{ source('raw', 'raw_' ~ domain) }}
    where {{ b }} is not null
    {% if not (outer_last and loop.last) %}union all{% endif %}
    {% endfor %}
    {% endfor %}

),

counted as (

    select
        domain, provider, breakdown, code,
        count(*)                                                        as n_rows,
        string_agg(distinct dataset_code order by dataset_code)         as datasets
    from long
    group by domain, provider, breakdown, code

),

seed as (

    select distinct breakdown, provider, source_code
    from {{ ref('breakdown_codes') }}

)

select
    c.*,
    s.source_code is not null                                           as in_seed

from counted as c
left join seed as s
    on c.breakdown = s.breakdown
    and c.provider = s.provider
    and c.code = s.source_code
order by domain, breakdown, provider, code
