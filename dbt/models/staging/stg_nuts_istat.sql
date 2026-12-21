-- One row per NUTS code in the ISTAT crosswalk (nuts_istat.csv maps several
-- ISTAT codes to each NUTS code). Aggregates written with ';' (Nord,
-- Mezzogiorno, Trentino-Alto Adige) overlap their components, so their
-- level is NULL: a filter on nuts_level can never pick them up by accident.
-- If two crosswalk rows give one NUTS code different names, DISTINCT keeps
-- both and the unique test on nuts_code fails.

select distinct
    nuts_code,
    if(strpos(nuts_code, ';') > 0, null, nuts_level) as nuts_level,
    nuts_name_it,
    nuts_name_en,
    nullif(region_code, '')                          as region_code,
    nullif(region_name, '')                          as region_name,
    nullif(macro_area, '')                           as macro_area,
    strpos(nuts_code, ';') > 0                       as is_aggregate

from {{ ref('nuts_istat') }}