# Adding a new domain

A checklist for adding a thematic area such as welfare or immigration, in the order that works, followed by [troubleshooting](#troubleshooting) for any run. `welfare` stands for the new domain's name throughout. Use the same name everywhere: it becomes a folder, a file prefix and a table name.

The labour domain is the better template for most cases. Look at the social economy when a dataset has several measures or many survey breakdowns.

**To add a dataset to an existing domain**, steps 1, 2, 4, 5 and 8 are enough. In step 5 the models already exist, so only the lists of datasets and indicators in `dbt/models/intermediate/_intermediate.yml` and the row floors change.

Work on a branch, and set the [test overrides](../README.md#testing-without-touching-production) before running anything, so that production is not touched until step 9.

---

## 1. Fetch the data

Create `ingestion/api_sources/welfare/` with an empty `__init__.py` and one module per provider. In each:

- One class inheriting from `BaseLoader`, with `SOURCE_ID` (`"istat"` or `"eurostat"`) and `DOMAIN` (`"welfare"`), and a `fetch()` method that returns one DataFrame per dataset.
- `df.attrs["dataset_code"]` set on every DataFrame, empty ones included. It names the raw file, and a dataset that comes back empty is reported by it.
- Requests through `self.session.get_with_retry()`, which retries and keeps within ISTAT's limit.
- ISTAT files read entirely as text, as `fetch_istat_csv()` does, and every column kept. Only the value becomes a number. Types inferred from the data lose leading zeros, and turn ISTAT's code `NA` into a missing value.

Dataset codes, filters and start years are written in the module. The `eurostat` and `istat` blocks in `config/settings.yaml` look like the place for them, but no code reads those blocks.

Then add the classes to `DOMAIN_INGESTION_CLASSES` in `run_ingest()`, in `run_pipeline.py`.

## 2. Declare the merge

Create `processing/integrate/merge_welfare.py` on the model of `merge_labour.py`. It holds no logic, only declarations:

- `ISTAT_DATASET_META` and `EUROSTAT_DATASET_META`: dataset code and a short description. The digest takes the expected datasets from these two names, so both must exist, even if one is empty.
- `SPEC`, a `DomainSpec` with those two, the list of `dimensions`, and `istat_renames` and `eurostat_renames` from raw column names to ours. Use an existing dimension name where the meaning is the same (`gender`, `age_group`, `education`, `citizenship`, `nace_code`).
- `merge_welfare(config)`, which returns `merge_domain(config, SPEC)`.

Then import the function in `processing/pipeline.py` and add it to `DOMAIN_PROCESSORS`.

`processing/integrate/common.py` does the work and needs no change. It fails on a raw column that is not declared, and when two rows of a dataset share every dimension. Both usually mean that a dimension is missing from the spec.

## 3. Enable the domain and load it

Set `enabled: true` for the domain in `config/settings.yaml`. Then, with the test overrides set:

```powershell
uv run python run_pipeline.py --domain welfare
```

This writes raw and processed files to the test folder and loads `dev_raw.raw_welfare`. `database/load_raw.py` needs no change, since it loads every enabled domain.

Read the log for ISTAT territorial codes "not found in nuts_istat.csv". They do not stop the run, but their rows end up with no territory and dbt leaves them out.

## 4. Look at the data, then fill the seeds

Add `raw_welfare` to the tables in `dbt/models/staging/_sources.yml`, and `welfare` to the `expected_groups` of `load_log` in the same file.

Profile the raw table before writing models: datasets and periods, data types and units, breakdown codes, flags. The analyses `merge_profile_datasets`, `merge_profile_types`, `merge_profile_breakdowns` and `merge_profile_flags` do this for the existing domains and can be copied. Then add rows to the seeds:

| Seed | Add | Without it |
|---|---|---|
| `processing/mappings/domain_sources.csv` | one row per dataset; `source_id` is the provider, an underscore and the dataset code | `source_in_seed` fails |
| `dbt/seeds/indicators.csv` | one row per new indicator, with `headline_age_group` for a labour-type rate | the test that links `indicator_map` to it fails |
| `dbt/seeds/indicator_map.csv` | one row per provider, dataset, data type and measure, with indicator and unit | `indicator_in_seed` fails |
| `dbt/seeds/breakdown_codes.csv` | one row per breakdown, provider and source code, with harmonised code, labels and `is_total` | the `not_null` test on that breakdown fails |
| `dbt/seeds/status_flags.csv` | any observation flag not listed | `status_in_seed` fails |
| `processing/mappings/nace_labels.csv` | any NACE code not listed | `nace_in_seed` fails |
| `dbt/seeds/countries.csv` | any country not listed, under Eurostat's code | `territory_in_seed` fails |
| `processing/mappings/nuts_istat.csv` | any ISTAT territorial code not listed | the rows are left out, see step 3 |

An indicator is the concept and the unit is the measure: volunteers in thousands and volunteers as a percentage are one indicator with two units. Give two providers the same harmonised code only if the categories mean the same.

Edit these files in VS Code, never in Excel (see [Reference CSVs](../README.md#reference-csvs)). A new column that holds codes must be declared as a string in `dbt/dbt_project.yml`.

## 5. Write the dbt models

| Model | Folder | What it does |
|---|---|---|
| `stg_welfare` | `dbt/models/staging/` | renames and types every column, turns blanks into NULL, labels out-of-scope rows with the `out_of_scope_reason` macro |
| `int_welfare` | `dbt/models/intermediate/` | keeps rows in scope, joins indicators, units and harmonised codes, computes the `is_total_*` and check flags; the `status_checks` macro handles flags |
| `fact_welfare` | `dbt/models/marts/welfare/` | selects keys, harmonised breakdowns, value and status from `int_welfare` |
| `mart_*` | `dbt/models/marts/welfare/` | one table per question, with labels |

Datasets and materialisation follow from the folder, so a new folder under `marts/` needs no configuration. The dimensions are built from the seeds and need no change.

Choose the source in the mart, not before. Marts about Italy use ISTAT, and comparisons between countries use Eurostat for every country, Italy included.

**Where tests go matters.** In `dbt build` a model's tests run after it is built. A failing test on a view stops everything downstream, and the tables keep last month's contents. A failing test on a table comes too late for that table. So:

- On `stg_welfare`: `not_null` on dataset, period and frequency; `accepted_values` on `out_of_scope_reason`; `all_null` on `obs_conf` and `obs_pre_break`.
- On `int_welfare`, blocking: the grain (`unique_combination`), the check flags (`accepted_values: [true]`), a row floor at about 90% of the first build (`min_row_count`), bounds for each unit (`values_within_bounds`), every expected dataset and indicator (`contains_values`), and `not_null` on each harmonised breakdown where the source has a code.
- On `int_welfare`, as a warning: `recent_by_group` on `extracted_at`, 45 days.
- On the fact and the marts: the grain again, and a row floor for each mart. These raise an alarm only.

Describe every column of the fact and the marts in the `.yml` file of the folder. That is where the [data dictionary](data_dictionary.md) sends readers.

## 6. Build and check in dev

```powershell
.\dbt\load_env.ps1
cd dbt
uv run dbt parse
uv run dbt build
```

`dev_raw` must also hold the other domains, or their models fail. If it does not, run `uv run python -m database.load_raw` from the root with only `AICCON_RAW_DATASET` set.

Compare a few figures with those the provider publishes. Tests find broken data, not a wrong label on a correct number. Then add the new tables to `dbt/analyses/build_counts.sql`.

## 7. Add the domain to the workflow

Add `welfare` to the `options` of the `domain` input in `.github/workflows/pipeline.yml`. If the code imports a new package, add it with `uv add` and commit `uv.lock`.

## 8. Add the domain to the digest

- `DOMAIN_MODULES` in `genai/facts.py`: the domain and its merge module.
- `DOMINI` in `genai/render.py`: its name in Italian.
- `genai/dataset_labels.csv`: an Italian label for each dataset. Without one the digest shows the code.

## 9. Run it in production, document, merge

Start the workflow by hand with **Use workflow from** set to the branch, stage `all` and the new domain. This writes to production. The list of domains in the form comes from the branch, so the new one is there.

When it is green, check `build_counts` with `--target prod` and complete the documentation in the same pull request: [data_dictionary.md](data_dictionary.md) (the table of questions, a section per mart, the datasets and reference lists), [source_log.md](source_log.md), [decisions.md](decisions.md) for every choice that is not obvious, and the domains and tables in the [README](../README.md).

---

## Troubleshooting

### While fetching

| Symptom | Meaning | What to do |
|---|---|---|
| HTTP 500 from `esploradati.istat.it` for every dataset | ISTAT outage | wait, then run again; the run in between uses the previous raw files |
| Every request to ISTAT refused, from one computer only | that address may have exceeded 5 requests a minute, which ISTAT blocks for one to two days | wait; do not retry in a loop |
| HTTP 413 from Eurostat | the response would be too large | split the request by one dimension, as the existing modules do |
| "dataset(s) returned no data" | the named datasets came back empty, the others were saved | look further up the log for the reason |

### While processing

| Error | Meaning | What to do |
|---|---|---|
| `UnknownColumnError`, columns not declared | the source has added a dimension or attribute | add it to `dimensions` in the merge module, and to the staging model; or to the ignored columns in `common.py` if it carries no data |
| `UnknownColumnError`, columns expected to be empty | an attribute has values for the first time, and it may change what the numbers mean | decide what it means before carrying it |
| `UnknownColumnError`, all-digit territory codes | ISTAT uses `REF_AREA` for something other than a territory, such as municipality types | check its codelist, then add the dataset to `municipality_flows` if that is the case |
| `DuplicateObservationError` | two rows share every dimension | find the column that tells them apart; the message shows examples |
| Warning "No raw parquet found" | a declared dataset has never been fetched | run stage `ingest`; otherwise `contains_values` on `dataset_code` fails later |

A domain that fails writes nothing, and its previous processed file is loaded instead.

### While building with dbt

The failing rows are in `dev_dbt_test__audit` or `aiccon_dbt_test__audit`. For the flag tests, query the view, which is replaced even when its tests fail. For example, from `dbt/`:

```powershell
uv run dbt show --limit 50 --inline "select distinct provider, dataset_code, data_type, measure from {{ ref('int_labour') }} where not indicator_in_seed"
```

| Failing test | Meaning | What to do |
|---|---|---|
| `territory_in_seed` | a country is not in `countries.csv`, or an Italian code is not in `nuts_istat.csv` | add it; Eurostat adds countries from time to time |
| `indicator_in_seed` | a combination of dataset, data type and measure is not in `indicator_map.csv` | find out what it measures, then add it |
| `source_in_seed` | the dataset is not in `domain_sources.csv` | add it, and check how `source_id` is written |
| `nace_in_seed` | a NACE code has no label | add it to `nace_labels.csv` |
| `status_in_seed` | an observation flag is not in `status_flags.csv` | look it up in the provider's codelist; a missing-value flag on a row with a value deserves a closer look |
| `unit_mult_agrees` | ISTAT declares another multiplier than the seed expects | check the size of the values before changing the seed: the numbers may have changed scale |
| `period_in_calendar` | the period is not in `dim_time` | check its format; the calendar ends in 2035 (`dbt_project.yml`) |
| `not_null` on a breakdown | a source code is not in `breakdown_codes.csv` | add it, deciding whether it is a total |
| `values_within_bounds` | a value is outside its unit's bounds, or the unit has none | check unit and multiplier first, then the bounds |
| `contains_values` | an expected dataset, indicator or category is missing | check whether it was fetched; if the source has dropped it, update the list and the merge module together |
| `min_row_count` | far fewer rows than usual | compare with `build_counts` and the digest |
| `unique_combination` | the grain is broken | a breakdown has started to vary, or a join matches twice |
| `accepted_values` on `frequency`, `unit_meas`, `wstatus` or an `is_total_*` column | something the models take as constant has changed | decide how to treat it, then change model and test |
| `all_null` | `obs_conf` or `obs_pre_break` has values for the first time | as above |
| `assert_italian_nuts_coverage` | a headline rate does not have exactly 105 provinces in some year | look at the years in the audit table |
| `assert_se_pivots_lose_nothing` | the volunteering or association mart does not carry every ISTAT value | a new unit or indicator needs a column in the mart and in the test |
| `assert_se_repeated_cells_agree` (warning) | datasets that publish the same cell disagree | ISTAT may have revised one before the other |
| `recent_by_group` on `extracted_at` (warning) | a dataset has not been extracted for more than 45 days | its fetch keeps failing: see above |
| `recent_by_group` on `loaded_at` (warning) | the domain was last loaded more than two days ago | normal in local builds, and after a manual run for the other domain only; otherwise the load failed |

Other dbt problems:

- **`BQ_PROJECT` not provided:** the window has no environment. Run `.\dbt\load_env.ps1` from the root.
- **No `dbt_project.yml` found:** run dbt from `dbt/`, or add `--project-dir dbt`.
- **A seed fails to load with a column such as `notes;;;`:** the CSV was saved from Excel. Restore it with `git restore` and edit it in VS Code.
- **A raw table is not found in dev:** `dev_raw` does not hold that domain. See step 6.
