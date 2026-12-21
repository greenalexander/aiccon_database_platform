# Maintenance & Expansion Guide

## How to add a new Domain (e.g., Welfare)

To add a new thematic area to the platform, follow these 4 steps:

### 1. Update `settings.yaml`
Add the new domain under the `domains:` key and define its API datasets:
```yaml
domains:
  welfare:
    enabled: true

eurostat:
  welfare:
    - dataset: "spr_exp_sum"
      label: "Social Protection Expenditure"
```

### 2. Create the Loaders 
Create new scripts in `ingestion/api_sources/welfare/`.
Inherit from `BaseLoader(domain="welfare")`. This ensures the raw files go into `raw/welfare/`.

### 3. Create new domain_merge file


### 4. Update the Pipeline 
In `processing/pipeline.py`, add a `process_welfare()` method.
- Use the `NutsMapper` to clean geography.
- Save the result as `processed/fact_welfare.parquet`.

### 5. Add the domain to dbt
- Source: add `raw_welfare` to `dbt/models/staging/_sources.yml`. `database/load_raw.py` loads every enabled domain into `aiccon_raw.raw_<domain>`, so it needs no change.
- Models: `stg_welfare` in `dbt/models/staging/`, `int_welfare` in `dbt/models/intermediate/`, and a fact table and marts in `dbt/models/marts/welfare/`, following the labour and social-economy models.

### 6. Update pipeline scripts
- domain_sources.csv, nace_labels.csv
- processing/pipeline.py
- run_pipeline.py

### 7. Add dbt tests for the new domain
Blocking tests (grain, seed and calendar flags, row floor, value bounds) go on the intermediate view, so that a failure keeps the fact table's previous contents. Recency is a warning.

### 8. Update docs
- Data_dictionary, decisions, source_log
- ReadMe


## Troubleshooting 
- API Errors: Check `pipeline_log.json`. If ISTAT is down, wait 1 hour and run `update_database.bat` again.
- Mapping Errors: If a NUTS code shows as "Unknown" in PowerBI, add the missing row to `processing/mappings/nuts_istat.csv`.
