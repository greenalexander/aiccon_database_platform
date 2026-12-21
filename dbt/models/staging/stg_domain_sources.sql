-- One row per dataset in domain_sources.csv, keyed on the dataset code.
-- source_id is "<provider>_<dataset_code>". Rows without a provider (RUNTS,
-- chambers of commerce, Agenzia delle Entrate) are planned manual sources
-- with no dataset yet; they are left out until they are loaded. The domain
-- column is dropped: one dataset can serve several domains.

select
    substr(source_id, length(provider) + 2) as dataset_code,
    source_id,
    provider,
    source_name,
    source_name_it,
    access_type,
    base_url_or_path,
    priority,
    update_frequency,
    territorial_levels,
    temporal_coverage,
    notes

from {{ ref('domain_sources') }}
where provider is not null
  and starts_with(source_id, provider || '_')