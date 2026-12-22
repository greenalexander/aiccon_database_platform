-- One row per row of raw_labour: renamed, explicitly typed, blank strings
-- turned into NULLs, and out-of-scope rows labelled with a reason instead
-- of being removed. Filtering happens in the intermediate layer.
--
-- Since the merge fix (December 2026) the raw table is lossless: every
-- dimension the APIs return, every edition of FORZLVMENS1_1, the unit
-- attributes and observation flags, and no indicator or unit. int_labour
-- maps dataset, data type and measure to indicator and unit (indicator_map
-- seed) and keeps the latest edition. Territory and NACE names in the raw
-- table are not taken: the dimensions and seeds supply them.
--
-- The reasons come from the out_of_scope_reason macro, shared with
-- stg_social_economy.

with source as (

    select * from {{ source('raw', 'raw_labour') }}

),

typed as (

    select
        nullif(trim(cast(source_id as string)), '')             as provider,
        nullif(trim(cast(dataset_code as string)), '')          as dataset_code,

        -- what the value measures: mapped to indicator and unit in int_labour
        nullif(trim(cast(data_type as string)), '')             as data_type,
        nullif(trim(cast(measure as string)), '')               as measure,

        -- value, unit attributes and observation flags
        cast(value as float64)                                  as value,
        nullif(trim(cast(unit_meas as string)), '')             as unit_meas,
        nullif(trim(cast(unit_mult as string)), '')             as unit_mult,
        nullif(trim(cast(obs_status as string)), '')            as status,
        nullif(trim(cast(obs_conf as string)), '')              as obs_conf,
        nullif(trim(cast(obs_pre_break as string)), '')         as obs_pre_break,

        -- period and edition
        cast(time as int64)                                     as year,
        nullif(trim(cast(frequency as string)), '')             as frequency,
        nullif(trim(cast(period_label as string)), '')          as period_label,
        nullif(trim(cast(edition as string)), '')               as edition,

        -- territory
        nullif(trim(cast(territory_source_code as string)), '') as territory_source_code,
        nullif(trim(cast(nuts_code as string)), '')             as nuts_code,
        cast(nuts_level as int64)                               as nuts_level,
        nullif(trim(cast(country_code as string)), '')          as country_code,

        -- breakdowns, harmonised in int_labour
        nullif(trim(cast(nace_code as string)), '')             as nace_code,
        nullif(trim(cast(adjustment as string)), '')            as adjustment,
        nullif(trim(cast(gender as string)), '')                as gender,
        nullif(trim(cast(age_group as string)), '')             as age_group,
        nullif(trim(cast(education as string)), '')             as education,
        nullif(trim(cast(citizenship as string)), '')           as citizenship,
        nullif(trim(cast(unemployment_duration as string)), '') as unemployment_duration,

        -- ISTAT NEET flows only, always at their totals (checked in int_labour)
        nullif(trim(cast(labprof_status_a as string)), '')      as labprof_status_a,
        nullif(trim(cast(euro_labour_status as string)), '')    as euro_labour_status,
        nullif(trim(cast(role_in_household as string)), '')     as role_in_household,

        safe_cast(extracted_at as timestamp)                    as extracted_at

    from source

),

dated as (

    select
        *,
        -- Edition codes such as 2026M12G2 (year, month, day) do not sort by
        -- date as text (2026M12G2 sorts before 2026M1G30), so each is
        -- parsed. NULL when a code does not parse, which the not_null test
        -- in _staging.yml catches.
        safe.date(
            safe_cast(regexp_extract(edition, r'^(\d{4})M') as int64),
            safe_cast(regexp_extract(edition, r'M(\d{1,2})G') as int64),
            safe_cast(regexp_extract(edition, r'G(\d{1,2})$') as int64)
        )                                                       as edition_date

    from typed

)

select
    *,
    {{ out_of_scope_reason('nuts_code') }} as out_of_scope_reason

from dated
