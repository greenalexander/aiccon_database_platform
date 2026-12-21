-- One row per dataset, keyed on dataset_code.
select * from {{ ref('stg_domain_sources') }}