-- Row counts and a few content checks for both domains, to compare a build
-- with the expected figures (or dev with prod, with --target prod).
--
-- From dbt/:
--   uv run dbt show -s build_counts --limit 50 --output json
--
-- Expected on 21 December 2026: fact_labour and mart_labour 416,948;
-- mart_labour_rates_regional 10,410; fact_social_economy 2,804 (1,374
-- Eurostat); mart_se_employment_eu 109; mart_se_local_units_regional 405;
-- dim_geography 35 country_seed rows (33, plus ME and UA from the
-- extraction of 21 December afternoon); no mart_labour row without a
-- territory name. Row counts change with every new extraction.

select 1 as position, 'fact_labour' as check_name, count(*) as n
from {{ ref('fact_labour') }}
union all
select 2, 'mart_labour', count(*)
from {{ ref('mart_labour') }}
union all
select 3, 'mart_labour_rates_regional', count(*)
from {{ ref('mart_labour_rates_regional') }}
union all
select 4, 'mart_labour rows without territory name', countif(nuts_name_en is null)
from {{ ref('mart_labour') }}
union all
select 5, 'dim_geography', count(*)
from {{ ref('dim_geography') }}
union all
select 6, 'dim_geography country_seed rows', countif(geo_source = 'country_seed')
from {{ ref('dim_geography') }}
union all
select 7, 'fact_social_economy', count(*)
from {{ ref('fact_social_economy') }}
union all
select 8, 'fact_social_economy Eurostat rows', countif(provider = 'eurostat')
from {{ ref('fact_social_economy') }}
union all
select 9, 'mart_se_employment_eu', count(*)
from {{ ref('mart_se_employment_eu') }}
union all
select 10, 'mart_se_employment_eu countries', count(distinct country_code)
from {{ ref('mart_se_employment_eu') }}
union all
select 11, 'mart_se_employment_eu zero values', countif(value = 0)
from {{ ref('mart_se_employment_eu') }}
union all
select 12, 'mart_se_local_units_regional', count(*)
from {{ ref('mart_se_local_units_regional') }}
union all
select 13, 'mart_se_local_units_regional zero values', countif(value = 0)
from {{ ref('mart_se_local_units_regional') }}
order by position
