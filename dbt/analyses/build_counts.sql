-- Row counts and a few content checks for both domains, to compare a build
-- with the expected figures (or dev with prod, with --target prod).
--
-- From dbt/:
--   uv run dbt show -s build_counts --limit 50 --output json
--
-- Expected after the merge fix (phase 2b, dev build from the extraction of
-- 21 December 2026, if it matches the baseline's):
--   fact_labour and mart_labour about 456,147 (baseline 421,899, plus the
--     cells TAXDISOCCU1_5, 1_6 and NEET1_9 share with other datasets);
--   FORZLVMENS1_1 1,420 (latest edition of each month);
--   TAXDISOCCU1_5, 1_6 and NEET1_9 together 54,468 (baseline 20,220);
--   mart_labour_rates_regional 10,410; no mart_labour row without a
--     territory name; dim_geography 35 country_seed rows;
--   fact_social_economy about 38,759: Eurostat 1,661, ISTAT about 37,098
--     (AVQ 34,282, VOLON1 2,348, VOLON_ORG1 468); 16 datasets;
--   mart_se_employment_eu 109; mart_se_local_units_regional 540.
-- Flagged rows were not predicted. Row counts change with every new
-- extraction.

select 1 as position, 'fact_labour' as check_name, count(*) as n
from {{ ref('fact_labour') }}
union all
select 2, 'mart_labour', count(*)
from {{ ref('mart_labour') }}
union all
select 3, 'fact_labour FORZLVMENS1_1 rows', countif(dataset_code = '150_873_DF_DCCV_FORZLVMENS1_1')
from {{ ref('fact_labour') }}
union all
select 4, 'fact_labour FORZLVMENS1_1 editions', count(distinct edition)
from {{ ref('fact_labour') }}
union all
select 5, 'fact_labour TAXDISOCCU1_5, 1_6 and NEET1_9 rows',
       countif(dataset_code in ('151_914_DF_DCCV_TAXDISOCCU1_5',
                                '151_914_DF_DCCV_TAXDISOCCU1_6',
                                '172_931_DF_DCCV_NEET1_9'))
from {{ ref('fact_labour') }}
union all
select 6, 'fact_labour rows with a status', countif(status is not null)
from {{ ref('fact_labour') }}
union all
select 7, 'mart_labour_rates_regional', count(*)
from {{ ref('mart_labour_rates_regional') }}
union all
select 8, 'mart_labour rows without territory name', countif(nuts_name_en is null)
from {{ ref('mart_labour') }}
union all
select 9, 'dim_geography', count(*)
from {{ ref('dim_geography') }}
union all
select 10, 'dim_geography country_seed rows', countif(geo_source = 'country_seed')
from {{ ref('dim_geography') }}
union all
select 11, 'fact_social_economy', count(*)
from {{ ref('fact_social_economy') }}
union all
select 12, 'fact_social_economy Eurostat rows', countif(provider = 'eurostat')
from {{ ref('fact_social_economy') }}
union all
select 13, 'fact_social_economy ISTAT rows', countif(provider = 'istat')
from {{ ref('fact_social_economy') }}
union all
select 14, 'fact_social_economy datasets', count(distinct dataset_code)
from {{ ref('fact_social_economy') }}
union all
select 15, 'fact_social_economy rows with a status', countif(status is not null)
from {{ ref('fact_social_economy') }}
union all
select 16, 'mart_se_employment_eu', count(*)
from {{ ref('mart_se_employment_eu') }}
union all
select 17, 'mart_se_employment_eu countries', count(distinct country_code)
from {{ ref('mart_se_employment_eu') }}
union all
select 18, 'mart_se_employment_eu zero values', countif(value = 0)
from {{ ref('mart_se_employment_eu') }}
union all
select 19, 'mart_se_local_units_regional', count(*)
from {{ ref('mart_se_local_units_regional') }}
union all
select 20, 'mart_se_local_units_regional zero values', countif(value = 0)
from {{ ref('mart_se_local_units_regional') }}
order by position
