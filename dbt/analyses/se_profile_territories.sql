-- Profiling raw_social_economy (dbt refactor, step 3). One row per
-- dataset, scope and code length. Scope reproduces the geography filter of
-- the retired build_db.py (and stg_labour): no territory, Extra-Regio, a foreign
-- sub-national code (all three out of scope), Italy at any level, or a
-- foreign country. For Italian codes, those missing from the crosswalk
-- (stg_nuts_istat), which would fail territory_in_seed.
--
-- From dbt/:
--   uv run dbt show -s se_profile_territories --limit 500 --output json

with raw as (

    select
        dataset_code,
        nullif(trim(nuts_code), '')                     as nuts_code,
        cast(nuts_level as string)                      as nuts_level
    from {{ source('raw', 'raw_social_economy') }}

),

classified as (

    select
        *,
        case
            when nuts_code is null
                then 'no_territory'
            when regexp_contains(nuts_code, r'^[A-Z]{2}Z+$')
                then 'extra_regio'
            when not (starts_with(nuts_code, 'IT') or length(nuts_code) = 2)
                then 'foreign_subnational'
            when starts_with(nuts_code, 'IT')
                then 'italy'
            else 'foreign_country'
        end                                             as scope
    from raw

)

select
    c.dataset_code,
    c.scope,
    length(c.nuts_code)                                 as code_length,
    string_agg(distinct c.nuts_level, ',')              as nuts_levels,
    count(*)                                            as n_rows,
    count(distinct c.nuts_code)                         as n_codes,
    string_agg(distinct c.nuts_code, ',' order by c.nuts_code limit 12) as example_codes,
    count(distinct if(c.scope = 'italy' and x.nuts_code is null, c.nuts_code, null))
                                                        as n_italian_not_in_crosswalk,
    string_agg(distinct if(c.scope = 'italy' and x.nuts_code is null, c.nuts_code, null), ',')
                                                        as italian_not_in_crosswalk

from classified as c
left join {{ ref('stg_nuts_istat') }} as x
    on x.nuts_code = c.nuts_code
group by c.dataset_code, c.scope, code_length
order by c.dataset_code, c.scope, code_length
