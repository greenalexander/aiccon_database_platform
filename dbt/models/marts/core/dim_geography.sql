-- One row per territory: every NUTS code in the ISTAT crosswalk, and every
-- other country in the countries seed (national figures, under Eurostat's
-- codes). Built from reference data only, not from the facts, so that a
-- failing test in one domain does not stop this table, and with it the
-- other domain's marts, from being rebuilt.
--
-- Every fact territory must be here: territory_in_seed, tested on
-- int_labour and int_social_economy, fails the build for an Italian code
-- missing from the crosswalk or a foreign code missing from the seed.
-- is_eu27 comes from the seed for every row, Italian ones included.

with crosswalk as (

    select
        nuts_code,
        nuts_level,
        'IT'                    as country_code,
        nuts_name_it,
        nuts_name_en,
        region_code,
        region_name,
        macro_area,
        is_aggregate,
        'nuts_istat'            as geo_source
    from {{ ref('stg_nuts_istat') }}

),

countries as (

    select
        country_code            as nuts_code,
        cast(0 as int64)        as nuts_level,
        country_code,
        name_it                 as nuts_name_it,
        name_en                 as nuts_name_en,
        cast(null as string)    as region_code,
        cast(null as string)    as region_name,
        cast(null as string)    as macro_area,
        false                   as is_aggregate,
        'country_seed'          as geo_source
    from {{ ref('countries') }}
    where country_code != 'IT'

),

territories as (

    select * from crosswalk
    union all
    select * from countries

)

select
    t.*,
    c.is_eu27

from territories as t
left join {{ ref('countries') }} as c
    on c.country_code = t.country_code
