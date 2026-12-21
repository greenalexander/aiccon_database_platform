-- Profiling for dim_geography over both domains and the country-names seed
-- (dbt refactor, step 3). One row per two-letter code other than IT found
-- in the in-scope labour rows (int_labour) or in raw_social_economy, with
-- the datasets of each domain that use it. A code that is not a country
-- (an aggregate such as EA or EU) would show here.
--
-- From dbt/:
--   uv run dbt show -s se_profile_countries --limit 500 --output json

with codes as (

    select nuts_code, 'labour' as domain, dataset_code
    from {{ ref('int_labour') }}
    where length(nuts_code) = 2 and nuts_code != 'IT'

    union all

    select trim(nuts_code), 'social_economy', dataset_code
    from {{ source('raw', 'raw_social_economy') }}
    where length(trim(nuts_code)) = 2 and trim(nuts_code) != 'IT'

)

select
    nuts_code,
    count(distinct if(domain = 'labour', dataset_code, null))           as n_labour_datasets,
    string_agg(distinct if(domain = 'social_economy', dataset_code, null), ', ')
                                                                        as social_economy_datasets,
    countif(domain = 'social_economy')                                  as n_social_economy_rows

from codes
group by nuts_code
order by nuts_code
