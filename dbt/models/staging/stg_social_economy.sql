-- One row per row of raw_social_economy: renamed, explicitly typed, blank
-- strings turned into NULLs, and out-of-scope rows labelled with a reason
-- instead of being removed. Filtering happens in the intermediate layer.
--
-- Periods: the merge stores time as an integer year and writes no
-- frequency. Every social-economy dataset is annual (checked 21 December
-- 2026: no NULL year, and no two rows describing the same cell), so the
-- frequency is set to A here and the period label is the year.
--
-- Codes: pandas read some ISTAT code columns as numbers, so they arrive as
-- INT64 (activity_type, education, labour_status, multi_membership), and
-- columns that no dataset fills arrive as all-NULL INT64 (legal form,
-- ETS classification, municipality type, association type). Every
-- descriptive column is cast to STRING, so a change of type upstream does
-- not change the output.

with source as (

    select * from {{ source('raw', 'raw_social_economy') }}

),

typed as (

    select
        nullif(trim(cast(source_id as string)), '')             as provider,
        nullif(trim(cast(dataset_code as string)), '')          as dataset_code,
        nullif(trim(cast(indicator_code as string)), '')        as indicator_code,
        cast(value as float64)                                  as value,
        nullif(trim(cast(unit as string)), '')                  as unit,
        cast(time as int64)                                     as year,
        'A'                                                     as frequency,
        cast(cast(time as int64) as string)                     as period_label,
        nullif(trim(cast(nuts_code as string)), '')             as nuts_code,
        cast(nuts_level as int64)                               as nuts_level,
        nullif(trim(cast(country_code as string)), '')          as country_code,
        nullif(trim(cast(nace_code as string)), '')             as nace_code,

        -- breakdowns shared with labour, harmonised in int_social_economy
        nullif(trim(cast(gender as string)), '')                as gender,
        nullif(trim(cast(age_group as string)), '')             as age_group,
        nullif(trim(cast(education as string)), '')             as education,

        -- breakdowns of the ISTAT volunteering surveys
        nullif(trim(cast(volunteering_form as string)), '')     as volunteering_form,
        nullif(trim(cast(activity_type as string)), '')         as activity_type,
        nullif(trim(cast(years_active as string)), '')          as years_active,
        nullif(trim(cast(labour_status as string)), '')         as labour_status,
        nullif(trim(cast(household_size as string)), '')        as household_size,
        nullif(trim(cast(econ_resources as string)), '')        as econ_resources,
        nullif(trim(cast(org_sector as string)), '')            as org_sector,
        nullif(trim(cast(org_type as string)), '')              as org_type,
        nullif(trim(cast(motivation as string)), '')            as motivation,
        nullif(trim(cast(personal_impact as string)), '')       as personal_impact,
        nullif(trim(cast(multi_membership as string)), '')      as multi_membership,

        -- empty in every dataset on 21 December 2026; not carried further
        nullif(trim(cast(legal_form_unified as string)), '')    as legal_form_unified,
        nullif(trim(cast(ets_classification as string)), '')    as ets_classification,
        nullif(trim(cast(municipality_type as string)), '')     as municipality_type,
        nullif(trim(cast(association_type as string)), '')      as association_type,

        safe_cast(extracted_at as timestamp)                    as extracted_at

    from source

)

select
    *,
    {{ out_of_scope_reason('nuts_code') }} as out_of_scope_reason

from typed
