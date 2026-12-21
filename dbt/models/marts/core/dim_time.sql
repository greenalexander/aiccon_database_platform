-- One row per period (year, quarter or month) between the years set in
-- dbt_project.yml (vars: time_spine_start_year, time_spine_end_year).
-- period_code is written exactly as the sources write periods
-- (2023, 2023-Q2, 2023-04), so facts join on it directly.

{% set start_year = var('time_spine_start_year') %}
{% set end_year = var('time_spine_end_year') %}

with years as (

    select year
    from unnest(generate_array({{ start_year }}, {{ end_year }})) as year

),

annual as (

    select
        cast(year as string)       as period_code,
        'A'                        as frequency,
        year,
        cast(null as int64)        as quarter,
        cast(null as int64)        as month,
        date(year, 1, 1)           as period_start,
        date(year, 12, 31)         as period_end
    from years

),

quarterly as (

    select
        format('%d-Q%d', year, q)          as period_code,
        'Q'                                as frequency,
        year,
        q                                  as quarter,
        cast(null as int64)                as month,
        date(year, 3 * q - 2, 1)           as period_start,
        last_day(date(year, 3 * q, 1))     as period_end
    from years, unnest(generate_array(1, 4)) as q

),

monthly as (

    select
        format('%d-%02d', year, m)         as period_code,
        'M'                                as frequency,
        year,
        div(m - 1, 3) + 1                  as quarter,
        m                                  as month,
        date(year, m, 1)                   as period_start,
        last_day(date(year, m, 1))         as period_end
    from years, unnest(generate_array(1, 12)) as m

)

select * from annual
union all
select * from quarterly
union all
select * from monthly