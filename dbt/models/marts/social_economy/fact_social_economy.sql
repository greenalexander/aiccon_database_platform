-- One row per in-scope social-economy observation: keys, measure and flags
-- only, as fact_labour. Descriptive attributes live in the dimensions and
-- seeds and are joined in the marts.
--
-- Two kinds of rows. Eurostat: nama_10r_3empers (employment, NACE O-U) and
-- sbs_r_nuts2021 (local units by NACE division), national figures for
-- every country and Italy at every level. ISTAT: the volunteering and
-- association surveys, Italy only, affected by the merge issue
-- (decisions.md, 2026-11-02) and used by no mart until it is fixed.
--
-- Built as a table. dbt build only rebuilds it when every test on
-- int_social_economy has passed, so a failing check leaves last month's
-- table.

select
    -- keys
    dataset_code,
    provider,
    indicator_code,
    unit,
    period_code,
    nuts_code,
    nace_code,

    -- breakdowns shared with labour, harmonised (NULL: no such breakdown)
    gender,
    age_group,
    education,

    -- breakdowns of the ISTAT volunteering surveys, as ISTAT writes them
    volunteering_form,
    activity_type,
    years_active,
    labour_status,
    household_size,
    econ_resources,
    org_sector,
    org_type,
    motivation,
    personal_impact,
    multi_membership,

    -- flags
    is_total_gender,
    is_total_age_group,
    is_total_education,
    is_total_nace,

    -- measure and provenance
    value,
    extracted_at

from {{ ref('int_social_economy') }}
