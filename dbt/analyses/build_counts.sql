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
-- Volunteering and association marts (phase 2c, dev build of 22 December
-- 2026, same extraction):
--   mart_se_volunteering 921 rows (VOLON1 687, VOLON_ORG1 234), 864 main
--     rows, 42 nested and 12 with nested codes; values: thousands 515, rate
--     516, share 171, hours 573 and 573, organised 234 and 234 (2,816, as
--     the fact); no thousands for the TOTAL form;
--   mart_se_association 17,163 rows, 16,779 main rows, 1,152 nested and 288
--     with nested codes; values: per 100 17,153, thousands 17,129 (34,282,
--     as the fact);
--   status_legend 17.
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
union all
select 21, 'mart_se_volunteering', count(*)
from {{ ref('mart_se_volunteering') }}
union all
select 22, 'mart_se_volunteering main rows', countif(is_main_row)
from {{ ref('mart_se_volunteering') }}
union all
select 23, 'mart_se_volunteering nested rows', countif(is_nested)
from {{ ref('mart_se_volunteering') }}
union all
select 24, 'mart_se_volunteering rows with nested codes',
       countif(has_nested)
from {{ ref('mart_se_volunteering') }}
union all
select 25, 'mart_se_volunteering volunteers_thousands',
       count(volunteers_thousands)
from {{ ref('mart_se_volunteering') }}
union all
select 26, 'mart_se_volunteering volunteers_rate_pct',
       count(volunteers_rate_pct)
from {{ ref('mart_se_volunteering') }}
union all
select 27, 'mart_se_volunteering volunteers_share_pct',
       count(volunteers_share_pct)
from {{ ref('mart_se_volunteering') }}
union all
select 28, 'mart_se_volunteering hours_total_thousands_4w',
       count(hours_total_thousands_4w)
from {{ ref('mart_se_volunteering') }}
union all
select 29, 'mart_se_volunteering hours_average_4w',
       count(hours_average_4w)
from {{ ref('mart_se_volunteering') }}
union all
select 30, 'mart_se_volunteering org_volunteers_thousands',
       count(org_volunteers_thousands)
from {{ ref('mart_se_volunteering') }}
union all
select 31, 'mart_se_volunteering org_volunteers_share_pct',
       count(org_volunteers_share_pct)
from {{ ref('mart_se_volunteering') }}
union all
select 32, 'mart_se_volunteering thousands for the TOTAL form',
       countif(volunteering_form = 'TOTAL' and volunteers_thousands is not null)
from {{ ref('mart_se_volunteering') }}
union all
select 33, 'mart_se_association', count(*)
from {{ ref('mart_se_association') }}
union all
select 34, 'mart_se_association main rows', countif(is_main_row)
from {{ ref('mart_se_association') }}
union all
select 35, 'mart_se_association nested rows', countif(is_nested)
from {{ ref('mart_se_association') }}
union all
select 36, 'mart_se_association rows with nested codes',
       countif(has_nested)
from {{ ref('mart_se_association') }}
union all
select 37, 'mart_se_association persons_per_100',
       count(persons_per_100)
from {{ ref('mart_se_association') }}
union all
select 38, 'mart_se_association persons_thousands',
       count(persons_thousands)
from {{ ref('mart_se_association') }}
union all
select 39, 'status_legend', count(*)
from {{ ref('status_legend') }}
order by position
