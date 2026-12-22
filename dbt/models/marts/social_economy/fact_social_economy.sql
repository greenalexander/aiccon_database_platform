-- One row per in-scope social-economy observation: keys, measure and flags
-- only, as fact_labour. Descriptive attributes live in the dimensions and
-- seeds and are joined in the marts.
--
-- Eurostat: nama_10r_3empers (employment, NACE O-U) and sbs_r_nuts2021
-- (local units by NACE division), national figures for every country and
-- Italy at every level. ISTAT, Italy only: the volunteering survey
-- (VOLON1_1 to 1_6, volunteers and volunteer hours), organised
-- volunteering (VOLON_ORG1_1 to 1_4) and associationism in Aspetti della
-- vita quotidiana (AVQ_PERSONE_129 to 132). Since the merge fix (December
-- 2026) every ISTAT data type and measure is a row of its own, with
-- indicator and unit from indicator_map.
--
-- Every breakdown is harmonised and has an is_total flag; a NULL code means
-- the dataset has no such breakdown. Rates and shares must not be summed
-- across breakdowns, and some codes are nested (parent_code in
-- int_breakdown_labels): sector 1 = 1_CULREC + 1_SPORT, labour status 11 =
-- 12 + 4 to 7, ED0-2 = ED0-1 + ED2.
--
-- status is the observation flag as the provider writes it; the
-- status_flags seed says what each code means.
--
-- Built as a table. dbt build only rebuilds it when every test on
-- int_social_economy has passed, so a failing check leaves last month's
-- table.

{% set breakdowns = ['gender', 'age_group', 'education',
                     'volunteering_form', 'activity_type', 'years_active',
                     'labour_status', 'labour_status_b', 'household_size',
                     'econ_resources', 'municipality_type',
                     'multi_membership', 'org_sector', 'org_type',
                     'motivation', 'personal_impact'] %}

select
    -- keys
    dataset_code,
    provider,
    indicator_code,
    unit,
    period_code,
    nuts_code,
    nace_code,

    -- harmonised breakdowns (NULL: the dataset has no such breakdown)
    {% for b in breakdowns %}
    {{ b }},
    {% endfor %}

    -- flags
    {% for b in breakdowns %}
    is_total_{{ b }},
    {% endfor %}
    is_total_nace,

    -- measure, its status and provenance
    value,
    status,
    extracted_at

from {{ ref('int_social_economy') }}
