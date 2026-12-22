-- One row per row of raw_social_economy: renamed, explicitly typed, blank
-- strings turned into NULLs, and out-of-scope rows labelled with a reason
-- instead of being removed. Filtering happens in the intermediate layer.
--
-- Since the merge fix (December 2026) the raw table is lossless: every
-- dimension the APIs return, the unit attributes and observation flags,
-- and no indicator or unit. int_social_economy maps dataset, data type and
-- measure to indicator and unit (indicator_map seed). lfsa_egan22d is no
-- longer in this domain. Codes arrive as strings; the casts keep the
-- output stable if a type changes upstream.
--
-- Municipality type: in VOLON1_6 and AVQ_PERSONE_132 ISTAT codes it in
-- REF_AREA. Processing moves it to municipality_type and gives those rows
-- Italy as their territory (decision D5).

with source as (

    select * from {{ source('raw', 'raw_social_economy') }}

),

typed as (

    select
        nullif(trim(cast(source_id as string)), '')             as provider,
        nullif(trim(cast(dataset_code as string)), '')          as dataset_code,

        -- what the value measures: mapped to indicator and unit in
        -- int_social_economy
        nullif(trim(cast(data_type as string)), '')             as data_type,
        nullif(trim(cast(measure as string)), '')               as measure,

        -- value, unit attributes and observation flags
        cast(value as float64)                                  as value,
        nullif(trim(cast(unit_meas as string)), '')             as unit_meas,
        nullif(trim(cast(unit_mult as string)), '')             as unit_mult,
        nullif(trim(cast(obs_status as string)), '')            as status,
        nullif(trim(cast(obs_conf as string)), '')              as obs_conf,
        nullif(trim(cast(obs_pre_break as string)), '')         as obs_pre_break,

        -- period
        cast(time as int64)                                     as year,
        nullif(trim(cast(frequency as string)), '')             as frequency,
        nullif(trim(cast(period_label as string)), '')          as period_label,

        -- territory
        nullif(trim(cast(territory_source_code as string)), '') as territory_source_code,
        nullif(trim(cast(nuts_code as string)), '')             as nuts_code,
        cast(nuts_level as int64)                               as nuts_level,
        nullif(trim(cast(country_code as string)), '')          as country_code,

        -- Eurostat nama_10r_3empers only, always EMP (checked in
        -- int_social_economy)
        nullif(trim(cast(wstatus as string)), '')               as wstatus,

        -- breakdowns, harmonised in int_social_economy
        nullif(trim(cast(nace_code as string)), '')             as nace_code,
        nullif(trim(cast(gender as string)), '')                as gender,
        nullif(trim(cast(age_group as string)), '')             as age_group,
        nullif(trim(cast(education as string)), '')             as education,
        nullif(trim(cast(volunteering_form as string)), '')     as volunteering_form,
        nullif(trim(cast(activity_type as string)), '')         as activity_type,
        nullif(trim(cast(years_active as string)), '')          as years_active,
        nullif(trim(cast(labour_status as string)), '')         as labour_status,
        nullif(trim(cast(labour_status_b as string)), '')       as labour_status_b,
        nullif(trim(cast(household_size as string)), '')        as household_size,
        nullif(trim(cast(econ_resources as string)), '')        as econ_resources,
        nullif(trim(cast(municipality_type as string)), '')     as municipality_type,
        nullif(trim(cast(multi_membership as string)), '')      as multi_membership,
        nullif(trim(cast(org_sector as string)), '')            as org_sector,
        nullif(trim(cast(org_type as string)), '')              as org_type,
        nullif(trim(cast(motivation as string)), '')            as motivation,
        nullif(trim(cast(personal_impact as string)), '')       as personal_impact,

        safe_cast(extracted_at as timestamp)                    as extracted_at

    from source

)

select
    *,
    {{ out_of_scope_reason('nuts_code') }} as out_of_scope_reason

from typed
