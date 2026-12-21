-- Fails with any Italian territory found in the facts but missing from
-- nuts_istat.csv. Carried over from test_integrity.py's equivalent check.
select nuts_code
from {{ ref('dim_geography') }}
where geo_source = 'derived'
  and country_code = 'IT'