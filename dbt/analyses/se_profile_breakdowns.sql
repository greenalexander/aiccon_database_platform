-- Profiling raw_social_economy (dbt refactor, step 3). One row per
-- descriptive column and dataset, for the pairs where the dataset fills the
-- column: how many distinct codes, how many rows leave it blank, and every
-- code with its row count. Used to decide which breakdowns to harmonise and
-- which code is each breakdown's total.
--
-- From dbt/:
--   uv run dbt show -s se_profile_breakdowns --limit 500 --output json

{% set breakdowns = ['nace_code', 'legal_form_unified', 'ets_classification',
                     'gender', 'age_group', 'volunteering_form',
                     'activity_type', 'years_active', 'education',
                     'labour_status', 'household_size', 'econ_resources',
                     'municipality_type', 'org_sector', 'org_type',
                     'motivation', 'personal_impact', 'multi_membership',
                     'association_type'] %}

with long as (

    {% for b in breakdowns %}
    select
        '{{ b }}'                                       as breakdown,
        dataset_code,
        nullif(trim(cast({{ b }} as string)), '')       as code
    from {{ source('raw', 'raw_social_economy') }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

counted as (

    select breakdown, dataset_code, code, count(*) as n_rows
    from long
    group by breakdown, dataset_code, code

)

select
    breakdown,
    dataset_code,
    count(code)                                         as n_codes,
    sum(if(code is null, n_rows, 0))                    as n_rows_blank,
    string_agg(if(code is null, null, format('%s (%d)', code, n_rows)), ', '
               order by code)                           as codes

from counted
group by breakdown, dataset_code
having count(code) > 0
order by breakdown, dataset_code
