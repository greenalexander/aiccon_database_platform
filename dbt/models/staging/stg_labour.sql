-- One row per row of raw_labour: renamed, explicitly typed, blank strings
-- turned into NULLs, and out-of-scope rows labelled with a reason instead
-- of being removed. Filtering happens in the intermediate layer.
--
-- The reasons reproduce database/build_db.py's _filter_geography exactly:
-- keep Italian codes at any level and two-letter (national) codes, and drop
-- Extra-Regio codes and rows whose territory the merge could not map.

with source as (

    select * from {{ source('raw', 'raw_labour') }}

),

typed as (

    select
        nullif(trim(cast(source_id as string)), '')             as provider,
        nullif(trim(cast(dataset_code as string)), '')          as dataset_code,
        nullif(trim(cast(indicator_code as string)), '')        as indicator_code,
        cast(value as float64)                                  as value,
        nullif(trim(cast(unit as string)), '')                  as unit,
        cast(time as int64)                                     as year,
        nullif(trim(cast(frequency as string)), '')             as frequency,
        nullif(trim(cast(period_label as string)), '')          as period_label,
        nullif(trim(cast(nuts_code as string)), '')             as nuts_code,
        cast(nuts_level as int64)                               as nuts_level,
        nullif(trim(cast(country_code as string)), '')          as country_code,
        nullif(trim(cast(nace_code as string)), '')             as nace_code,
        nullif(trim(cast(gender as string)), '')                as gender,
        nullif(trim(cast(age_group as string)), '')             as age_group,
        nullif(trim(cast(education as string)), '')             as education,
        nullif(trim(cast(citizenship as string)), '')           as citizenship,
        nullif(trim(cast(adjustment as string)), '')            as adjustment,
        nullif(trim(cast(unemployment_duration as string)), '') as unemployment_duration,
        safe_cast(extracted_at as timestamp)                    as extracted_at

    from source

)

select
    *,
    case
        when nuts_code is null
            then 'no_territory'
        when regexp_contains(nuts_code, r'^[A-Z]{2}Z+$')
            then 'extra_regio'
        when not (starts_with(nuts_code, 'IT') or length(nuts_code) = 2)
            then 'foreign_subnational'
    end as out_of_scope_reason

from typed