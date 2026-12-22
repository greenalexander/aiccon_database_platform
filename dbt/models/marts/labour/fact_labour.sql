-- One row per in-scope labour observation: keys, measure and flags only.
-- Everything descriptive (territory names, indicator labels, year and
-- frequency of the period, breakdown labels) lives in the dimensions and
-- seeds, and is joined in the marts.
--
-- The source codes (*_source in int_labour) are left out. Within one
-- provider, breakdown_codes maps source codes to harmonised codes one to
-- one, so provider plus harmonised code gives the source code back.
--
-- status is the observation flag as the provider writes it (Eurostat
-- letters such as bdu, ISTAT codes such as p); the status_flags seed says
-- what each means. edition is set for FORZLVMENS1_1 only: the release the
-- value comes from, the latest for each observation.
--
-- Built as a table. dbt build only rebuilds it when every test on
-- int_labour has passed, so a failing check leaves last month's table.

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
    gender,
    age_group,
    education,
    citizenship,
    adjustment,
    unemployment_duration,

    -- flags
    is_total_gender,
    is_total_age_group,
    is_total_education,
    is_total_citizenship,
    is_total_adjustment,
    is_total_unemployment_duration,
    is_total_nace,
    is_headline,

    -- measure, its status and provenance
    value,
    status,
    edition,
    edition_date,
    extracted_at

from {{ ref('int_labour') }}
