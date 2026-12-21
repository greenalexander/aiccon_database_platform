-- One row per territory: every NUTS code in the ISTAT crosswalk, plus any
-- code found in the facts but not in the crosswalk (national figures for
-- other countries, with names to come from a country seed). A derived
-- Italian code would mean the crosswalk is incomplete:
-- tests/assert_no_derived_italian_territory.sql then fails the build.

with crosswalk as (

    select
        nuts_code,
        nuts_level,
        'IT'          as country_code,
        nuts_name_it,
        nuts_name_en,
        region_code,
        region_name,
        macro_area,
        is_aggregate,
        'nuts_istat'  as geo_source
    from {{ ref('stg_nuts_istat') }}

),

fact_codes as (

    select distinct nuts_code from {{ ref('int_labour') }}

),

derived as (

    select
        f.nuts_code,
        if(length(f.nuts_code) = 2, 0, null) as nuts_level,
        left(f.nuts_code, 2)                 as country_code,
        cast(null as string)                 as nuts_name_it,
        cast(null as string)                 as nuts_name_en,
        cast(null as string)                 as region_code,
        cast(null as string)                 as region_name,
        cast(null as string)                 as macro_area,
        false                                as is_aggregate,
        'derived'                            as geo_source
    from fact_codes as f
    left join crosswalk as c using (nuts_code)
    where c.nuts_code is null

)

select * from crosswalk
union all
select * from derived