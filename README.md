# aiccon-data

A contextual statistics platform for social economy research at AICCON. It collects data from Eurostat and ISTAT every month, harmonises them into one BigQuery database with shared definitions, tests the result, and serves it to PowerBI.

Two domains are active: the **social economy** (volunteering, participation in associations, employment and local units in social sectors) and the **labour market** (employment, unemployment, inactivity, NEETs and labour force, down to Italian provinces and across countries). Welfare, immigration, poverty, SDGs, housing and civil society are planned, and nothing has been built for them yet.

The pipeline runs on GitHub Actions on the 1st of each month. Python fetches the data and loads it into BigQuery, dbt builds and tests the tables people use, and a short digest in Italian tells colleagues what changed. The same workflow can be started by hand.

**To use the data**, start from the [data dictionary](docs/data_dictionary.md): which table answers which question, the filters each needs, and the caveats. This README covers how the platform is built and run.

---

## Stack

| Layer | Technology | Why |
|---|---|---|
| Ingestion and processing | Python 3.12, `pandas`, `pyarrow` | Mature libraries for statistical APIs and parquet |
| File storage | Google Cloud Storage | Keeps every month's raw and processed files as dated parquet |
| Database | BigQuery | Serverless, with a native PowerBI connector |
| Transformation and tests | dbt Core 1.12 with the BigQuery adapter | SQL models with tests, which stop bad data before it reaches the tables in use |
| Orchestration | GitHub Actions | Monthly schedule and manual runs, no infrastructure to manage, free for public repositories |
| Cloud authentication | Workload Identity Federation | No long-lived Google key stored in GitHub |
| Monthly digest | Gemini API, free tier | Python computes every fact; Gemini writes only the opening paragraph, which is checked |
| Local development | uv, DuckDB | uv manages the Python environment; DuckDB for a quick look at parquet files |
| Query app (*planned*) | Streamlit and Gemini | Questions in plain language, answered with SQL over `aiccon_marts` |

---

## Architecture

```
Eurostat and ISTAT APIs
        ↓  ingest     run_pipeline.py --stage ingest
raw parquet           GCS: aiccon-data/raw/{domain}/         one file per dataset and month
        ↓  process    run_pipeline.py --stage process
processed parquet     GCS: aiccon-data/processed/{domain}/   one file per domain and month
        ↓  database   run_pipeline.py --stage database
aiccon_raw            BigQuery: raw_labour, raw_social_economy, load_log
        ↓  dbt build
aiccon_staging        BigQuery: seeds, staging and intermediate views; most tests run here
        ↓  only if those tests pass
aiccon_marts          BigQuery: dimensions, facts and marts
        ↓
PowerBI               query app (planned)
```

The monthly digest is a side branch: it compares this month's processed files with the previous ones and does not read BigQuery.

**Python loads, dbt decides.** Processing is lossless. It adds NUTS codes, stacks the datasets of a domain and keeps every dimension the APIs return. It removes nothing but rows without a value and EU and euro-area aggregates, and it fails if two rows of a dataset are indistinguishable. Which dataset, edition, indicator and unit to use is decided in dbt, where the choice is visible and tested.

**Views inside, tables outside.** Staging and intermediate models are views; everything in `aiccon_marts` is a table. Tests that must block sit on the views. When one fails, dbt skips what is built from it, so the tables keep last month's contents instead of showing wrong data.

| BigQuery dataset | Written by | Contents |
|---|---|---|
| `aiccon_raw` | `database/load_raw.py` | Each domain's latest processed file, unchanged, and `load_log`, one row per load |
| `aiccon_staging` | dbt | Nine seeds, `stg_*` views (renamed, typed, out-of-scope rows labelled) and `int_*` views (indicators, units and codes harmonised) |
| `aiccon_marts` | dbt | `dim_*`, `fact_*`, `mart_*` and `status_legend` |
| `aiccon_dbt_test__audit` | dbt | One table per test with the rows that failed it, empty when it passes |

Local builds write to `dev_staging`, `dev_marts` and `dev_dbt_test__audit`, and read `dev_raw`, so they never touch production.

---

## Tables in `aiccon_marts`

| Table | One row per |
|---|---|
| `mart_labour_rates_regional` | Italian territory, year, indicator and gender: ISTAT headline rates |
| `mart_labour` | labour observation, with labels: every dataset, frequency and breakdown |
| `mart_se_employment_eu` | country and year: employment in NACE sections O to U |
| `mart_se_local_units_regional` | Italian territory, year and NACE division: local units |
| `mart_se_volunteering` | volunteering survey cell, 2013 and 2023, measures side by side |
| `mart_se_association` | association survey cell, yearly from 2010, rate and thousands side by side |
| `fact_labour`, `fact_social_economy` | observation, codes only |
| `dim_geography`, `dim_time`, `dim_indicator`, `dim_source` | territory, period, indicator, dataset |
| `status_legend` | provider and observation flag |

Facts and dimensions join on codes (`nuts_code`, `period_code`, `indicator_code`, `dataset_code`), not on numeric keys. Filters and caveats are in the [data dictionary](docs/data_dictionary.md), and column definitions in the `.yml` files beside the models in `dbt/models/marts/`.

---

## Data sources

| Source | Access | What is held |
|---|---|---|
| Eurostat | JSON API | From 2021. National figures for EU members and nine other European countries; Italy also by region, and by province for `nama_10r_3empers` |
| ISTAT | SDMX REST API (`esploradati.istat.it/SDMXWS/rest`) | Italy. Labour from 2015 (NEET from 2018; regions and provinces from 2018), volunteering 2013 and 2023, associations from 2010 |

The start years are set in the fetch modules under `ingestion/api_sources/`. The 28 datasets are listed in the [data dictionary](docs/data_dictionary.md#datasets), and notes on each source in [`docs/source_log.md`](docs/source_log.md).

ISTAT limits its SDMX service to 5 queries per minute per IP address and blocks addresses that exceed it for one to two days. `base_loader.py` therefore spaces requests to ISTAT at least 13 seconds apart, retries included, which adds about five minutes to a full run.

RUNTS, the Registro Imprese and Agenzia delle Entrate have no API in use here and are not loaded. Files downloaded by hand would go in `ingestion/manual_sources/`, which Git ignores, with an entry in `docs/source_log.md`.

---

## Repository structure

```
aiccon_database_platform/
├── run_pipeline.py                  entry point: ingest → process → database
├── ingestion/
│   ├── api_sources/{domain}/        one fetch module per provider
│   └── loaders/
│       ├── base_loader.py           configuration, retries, ISTAT pacing, raw parquet
│       └── gcs_uploader.py          processed parquet and pipeline log
├── processing/
│   ├── pipeline.py                  runs the merge of each active domain
│   ├── harmonise/nuts_mapper.py     ISTAT territorial codes → NUTS codes
│   ├── integrate/
│   │   ├── common.py                the lossless merge shared by all domains
│   │   ├── merge_labour.py          datasets and dimensions of the labour domain
│   │   └── merge_social_economy.py  the same for the social economy
│   └── mappings/                    reference CSVs read by Python and by dbt
├── database/load_raw.py             processed parquet → aiccon_raw
├── dbt/
│   ├── dbt_project.yml, profiles.yml
│   ├── load_env.ps1                 loads config/.env into a PowerShell window
│   ├── seeds/                       reference CSVs read by dbt only
│   ├── models/                      staging/, intermediate/, marts/ (core, labour, social_economy)
│   ├── macros/                      SQL rules shared by both domains
│   ├── tests/                       single tests, and reusable ones in generic/
│   └── analyses/                    queries for checking and profiling, never built
├── genai/                           monthly digest
├── tests/                           offline Python tests (pytest)
├── config/
│   ├── settings.yaml                storage layout, active domains, digest settings
│   └── .env.example                 template for local environment variables
├── docs/
│   ├── data_dictionary.md           reader's guide to the tables
│   ├── decisions.md                 decisions, with reasons
│   ├── adding_new_domain.md         checklist for a new domain
│   └── source_log.md                notes on each source
├── .github/
│   ├── workflows/pipeline.yml       monthly schedule and manual runs
│   └── scripts/dbt_summary.py       dbt results → the run's Summary page
├── pyproject.toml, uv.lock          dependencies, locked
└── scratch/                         local outputs (not in Git)
```

---

## Local setup

**Requirements**: Python 3.12, [uv](https://docs.astral.sh/uv/), and access to the Google Cloud project `aiccon-database-platform`. Commands are for PowerShell.

```powershell
git clone https://github.com/greenalexander/aiccon_database_platform.git
cd aiccon_database_platform
uv sync
copy config\.env.example config\.env
```

`uv sync` creates `.venv` from `uv.lock` with the pipeline's packages, dbt and the local tools (Jupyter, DuckDB, pytest). Then edit `config/.env`:

| Variable | Value |
|---|---|
| `GCS_BUCKET` | `data-aiccon-database-platform` |
| `BQ_PROJECT` | `aiccon-database-platform` |
| `GOOGLE_APPLICATION_CREDENTIALS` | path to the local service account key, e.g. `config/service-account-key.json` |
| `GEMINI_API_KEY` | only to write the digest's paragraph locally (see [Monthly digest](#monthly-digest-gemini)) |

The Python code loads `config/.env` if it exists and never overrides variables already set, so the same code runs unchanged in GitHub Actions, where there is no `.env`. dbt does not read `.env`: `dbt\load_env.ps1` loads it into the PowerShell window instead.

Local runs authenticate as `aiccon-pipeline@aiccon-database-platform.iam.gserviceaccount.com` with a key file. The key must never be committed: `.gitignore` excludes `.env` and every `*.json` file. GitHub Actions does not use it.

**Dependencies.** Add a package the pipeline imports with `uv add <package>`, a local tool with `uv add --group dev <package>`, and commit `uv.lock`. GitHub Actions installs with `uv sync --locked`, which fails if the lock does not match `pyproject.toml`. dbt is pinned to 1.12. Do not install the PyPI package called `dbt`, which is version 2.

---

## Running the pipeline

**A local run writes to production** unless the test overrides below are set: to the same bucket, and to `aiccon_raw`, which the production views read at once. For production, prefer a manual run on GitHub.

```powershell
uv run python run_pipeline.py                            # all stages, all active domains
uv run python run_pipeline.py --stage process            # one stage: ingest, process or database
uv run python run_pipeline.py --domain social_economy    # one domain
```

The command ends with exit code 1 if any stage fails, including a dataset that an API did not return. Later stages still run.

`run_pipeline.py` stops at `aiccon_raw`. The tables people use are built by dbt, a separate step.

### Running dbt

Each new PowerShell window needs the environment loaded once, from the repository root. dbt commands are then run from `dbt/`:

```powershell
.\dbt\load_env.ps1
cd dbt
uv run dbt parse                     # checks YAML and templates in seconds, without BigQuery
uv run dbt build                     # seeds, models and tests into the dev_ datasets
uv run dbt build -s int_labour+      # one model and everything built from it
uv run dbt show -s build_counts --limit 50 --output json    # run an analysis
uv run dbt show --inline "select count(*) as n from {{ ref('mart_labour') }}"
```

The default target is `dev`. `--target prod` points a command at the production datasets: useful with `dbt show` to check figures, while `dbt build --target prod` is normally left to GitHub Actions. A full build has 228 nodes (9 seeds, 21 models, 198 tests) and takes about three and a half minutes.

### Testing without touching production

Two variables redirect everything Python writes. They last for the PowerShell window in which they are set.

```powershell
$env:AICCON_GCS_PREFIX = "aiccon-data-test"    # files go under another folder of the bucket
$env:AICCON_RAW_DATASET = "dev_raw"            # raw tables go where dbt's dev target reads them
uv run python run_pipeline.py
```

Then build with dbt's default target. To work on dbt alone with current data, set only `AICCON_RAW_DATASET` and run `uv run python -m database.load_raw`, which copies production's latest processed files into `dev_raw`. `Remove-Item Env:AICCON_GCS_PREFIX` clears a variable.

The offline tests of the merge and of the digest need no network: `uv run pytest`. GitHub Actions does not run them.

### What to run after a change

| Change | Run |
|---|---|
| A dbt model, test or seed | `dbt build` |
| Codes in `nuts_istat.csv`, or a merge module | stage `process`, stage `database`, then `dbt build` |
| A fetch module | all stages for that domain, then `dbt build` |
| A country that Eurostat publishes for the first time | add it to `dbt/seeds/countries.csv`, then `dbt build` |
| `uv.lock` | a manual run on the branch, since it changes what GitHub Actions installs |
| Documentation, or descriptions in dbt's `.yml` files | `dbt parse` |

To test a branch in production conditions, start the workflow by hand and choose the branch under **Use workflow from**. Such a run writes to production like any other. Pull requests show no checks, because the workflow has no pull request trigger.

### Reference CSVs

Each reference CSV exists once. Those in `processing/mappings/` are seeds too: dbt loads every CSV in that folder. One meant for Python alone needs `+enabled: false` under `seeds:` in `dbt_project.yml`. Code columns are declared as strings there, so that `01` keeps its zero.

Edit the CSVs in VS Code and never save them from Excel. With Italian regional settings Excel splits lines at semicolons and adds `;;;` to the end of each, which breaks the load.

---

## Automated runs (GitHub Actions)

The workflow is `.github/workflows/pipeline.yml`.

### When it runs

- **On schedule:** 06:17 UTC on the 1st of every month (07:17 in Italy in winter, 08:17 in summer). GitHub's schedule is best effort: a run can start hours late or be dropped, and a dropped run sends no message. If there is no run by the 2nd, start one by hand with stage `all`, domain `all` and the digest ticked.
- **By hand:** **Actions → Monthly pipeline → Run workflow**. Choose a stage (`all`, `ingest`, `process`, `database`), a domain (`all`, `social_economy`, `labour`) and whether to write this month's digest, which is off by default because it overwrites the existing one. Stage `database` makes no API calls: it reloads the latest processed files and rebuilds dbt.

Only one run is active at a time; a second one waits.

### What a run does

1. Checks out the repository on a fresh Ubuntu machine and authenticates to Google Cloud.
2. Installs uv, Python 3.12 and the locked packages, without the local tools.
3. **Run pipeline:** `run_pipeline.py` with the chosen stage and domain.
4. **Build dbt models:** `dbt build --target prod`, when the stage is `all` or `database`. It always builds both domains.
5. **Summarise dbt run** and **Keep dbt artefacts:** a table of results on the run's Summary page under "dbt build", and `run_results.json` and `dbt.log`, which can be downloaded for 7 days.
6. **Write monthly digest:** always on schedule, on manual runs only if ticked. A second job publishes it as a GitHub release.

Steps 4 to 6 run even if the pipeline step failed, but not if the run was cancelled or never got that far.

### What happens when something fails

| What fails | Effect on the data | Run |
|---|---|---|
| A dataset cannot be fetched | Processing uses its latest earlier raw file; the digest lists it as not updated | fails |
| Processing of a domain | Nothing is written for it; its previous processed file is loaded | fails |
| The load of a raw table | The previous table stays | fails |
| A blocking dbt test | The tables built from it are skipped and keep their contents | fails |
| A dbt test on a fact or mart | That table has already been replaced, so the test is an alarm; anything built from it is skipped | fails |
| A dbt warning, such as a dataset not extracted for more than 45 days | None | passes |
| Gemini | The digest uses its template paragraph | passes |
| Reading or writing the digest's files | No digest | fails |

### Authentication: Workload Identity Federation

No service account key is stored in GitHub. On each run, GitHub issues a short-lived signed token identifying the repository; Google exchanges it for a short-lived token for a dedicated service account. The rationale is in `docs/decisions.md`.

| Component | Value |
|---|---|
| Workload identity pool | `github` (global) |
| Provider | `aiccon-data-repo`, issuer `https://token.actions.githubusercontent.com` |
| Attribute condition | `assertion.repository == 'greenalexander/aiccon_database_platform'` |
| Service account | `github-actions-pipeline@aiccon-database-platform.iam.gserviceaccount.com` |
| Its roles | `roles/storage.objectAdmin` and `roles/storage.bucketViewer` on the bucket; `roles/bigquery.dataEditor` and `roles/bigquery.jobUser` on the project |
| Who may impersonate it | `roles/iam.workloadIdentityUser` granted to `principalSet://.../workloadIdentityPools/github/attribute.repository/greenalexander/aiccon_database_platform` |

**If the repository is renamed or moved** (for example to an AICCON organisation account), authentication will stop working until both the attribute condition and the `workloadIdentityUser` binding are updated to the new `owner/repo` name.

`roles/storage.bucketViewer` is needed because BigQuery reads the bucket's metadata (`storage.buckets.get`) when it loads a file from Cloud Storage, and `objectAdmin` does not include that permission.

### Configuration: repository variables and one secret

The workflow reads four **repository variables** (Settings → Secrets and variables → Actions → Variables). None of them is a credential.

| Variable | Value |
|---|---|
| `GCP_WORKLOAD_IDENTITY_PROVIDER` | `projects/1080974298195/locations/global/workloadIdentityPools/github/providers/aiccon-data-repo` |
| `GCP_SERVICE_ACCOUNT` | `github-actions-pipeline@aiccon-database-platform.iam.gserviceaccount.com` |
| `GCS_BUCKET` | `data-aiccon-database-platform` |
| `BQ_PROJECT` | `aiccon-database-platform` |

It also reads one **secret**, `GEMINI_API_KEY`, for the monthly digest. It is passed only to the digest step, and GitHub masks it as `***` in logs.

### Notifications

GitHub emails the outcome of a run according to your personal notification settings (the Actions section of your GitHub notification settings, where you can choose to be notified of failed runs only). Notifications for **manual** runs go to whoever started the run. Notifications for **scheduled** runs go to whoever created the workflow or last edited its `cron` line, or to whoever last re-enabled the workflow after it was disabled.

### Keeping the schedule alive

In public repositories, GitHub disables scheduled workflows after 60 days without repository activity; according to user reports, it emails a warning a few days beforehand. During active development this does not arise. If it happens, open **Actions → Monthly pipeline** and click **Enable workflow**. To prevent it during a quiet period, push any commit. An empty commit should be enough, though GitHub does not document exactly what counts as activity: `git commit --allow-empty -m "Keep scheduled workflow active"` then `git push`.

### Cost

GitHub Actions is free for public repositories on standard runners. BigQuery and Cloud Storage use is designed to stay within the free tier (10 GB of storage and 1 TB of queries per month in BigQuery). Loads from Cloud Storage are free, and every dbt query is capped at 1 GB billed in `dbt/profiles.yml`. Gemini calls use a separate project with no billing account, so they cannot be charged.

---

## When a run fails

1. Open the run in the Actions tab. The **Summary** page lists every dbt node that did not succeed, with its message. For anything else, open the job **pipeline** and expand the step with the red cross.
2. **HTTP 500 errors from `esploradati.istat.it`** mean an ISTAT outage. They last from hours to a day, and the data browser can work while the SDMX service does not. Nothing is lost: the run uses the previous raw files. Check `https://esploradati.istat.it/SDMXWS/rest/dataflow/all/all/latest` in a browser and, when it returns XML again, run the workflow with stage `all` and the digest ticked. There is deliberately no automatic retry.
3. **A failed dbt test** leaves its failing rows in `aiccon_dbt_test__audit`, in a table named after the test, replaced on every run. For `accepted_values` tests the table holds only the values and their counts; query the tested view for the rows.
4. **A failed processing stage** names the dataset and the cause in the log: an undeclared column, or rows that share every dimension.
5. `pipeline_log.json`, in `aiccon-data/database/` in the bucket, summarises the most recent run of `run_pipeline.py`.

To reproduce a failure, set the test overrides and run one stage and one domain, or one module. With `AICCON_GCS_PREFIX` set, stage `process` reads the raw files in the test folder, so run stage `ingest` there first.

```powershell
uv run python run_pipeline.py --stage process --domain social_economy
uv run python -m ingestion.api_sources.social_economy.istat
uv run python -m processing.integrate.merge_social_economy
uv run python -m database.load_raw --domain social_economy
```

What each error and each failing test means, and how to fix it, is in [Adding a new domain](docs/adding_new_domain.md#troubleshooting).

dbt never drops the table of a model or test that has been removed or renamed. Changing a test's arguments also renames its audit table. Such orphans stay in BigQuery until dropped by hand.

---

## Monthly digest (Gemini)

After each scheduled run, `genai/summarise.py` writes a short digest in Italian for colleagues: which datasets were refreshed, which gained new periods, which were not updated and which are missing. It describes the release, not the statistics: it reports no values.

### How it works

1. `facts.py` compares this month's processed parquet with the most recent earlier one, per domain, using metadata only (dataset codes, period labels, row counts, extraction times). A dataset is *updated* if its extraction time advanced; *not updated* if it did not, which means processing fell back to an older raw file, typically after an ISTAT outage; *missing* if it is configured in the domain's merge module but absent; and *new* if it was not in the previous file. A month with no earlier file is a *baseline*.
2. `overview.py` asks Gemini for the opening paragraph only. Gemini sees each fact as a placeholder, such as `{n_aggiornati}`, together with its value, and must write the placeholder. The paragraph is rejected if it contains a digit, a number word, a month name, a quantifier, a trend word, formatting, or an unknown or missing placeholder. Python then substitutes the values, so every number in the digest comes from Python.
3. Models are tried in the order listed under `genai.models` in `config/settings.yaml`. If none returns an acceptable paragraph, a deterministic template paragraph is used. Gemini can never make the run fail.
4. `render.py` builds the rest of the digest deterministically: new periods, items to check, and a table of the other datasets.
5. `summarise.py` writes `summaries/YYYY-MM.json` to GCS (the audit record: facts, every Gemini attempt including rejected text, settings and prompt version), then `summaries/YYYY-MM.md`. On GitHub it also appends the digest to the run's Summary page.

The checks guarantee that numbers, months and dataset names are correct. They cannot guarantee nuance: a paragraph can follow every rule and still word a fact loosely, which is why the prompt is versioned and every accepted paragraph is kept in the audit record.

### Outputs and visibility

The Actions log shows statuses, model names, HTTP status codes and token counts, never prompts or Gemini output. The digest itself appears on the run's Summary page, which is public because the repository is public; it contains only dataset names, periods and counts.

Each digest is also published as a GitHub release (tag `digest-YYYY-MM`) by a separate job that has write access to the repository but no Google credentials; colleagues read it on the repository's Releases page.

### Gemini setup

The API key belongs to a separate Google Cloud project, `aiccon-digest`, which has no billing account, so every call uses the Gemini API free tier and none can be billed. **Do not create Gemini keys in `aiccon-database-platform`**: billing is enabled there, so its calls would be charged. The key is an AI Studio authorisation key, restricted to the Gemini API, stored as the GitHub secret `GEMINI_API_KEY` and, for local runs, in `config/.env`. Free-tier limits apply per project and model and are shown on AI Studio's rate limit page. The reasons for these choices are in `docs/decisions.md`.

### Running it

```powershell
uv run python -m genai.summarise --month 2026-11 --no-upload            # writes to scratch/
uv run python -m genai.summarise --month 2026-11 --no-upload --no-llm   # template paragraph, no Gemini call
uv run python -m genai.summarise                                        # current month, writes to GCS
uv run python -m genai.facts --out scratch/facts.json                   # the facts alone
uv run python -m genai.overview --facts scratch/facts.json --dry-run    # the prompt, without calling Gemini
```

Running the digest for a month overwrites that month's files. A run makes at most nine Gemini requests: three models, three tries each.

Dataset labels are in `genai/dataset_labels.csv`; a dataset without a label appears under its code.

---

## Adding a new domain

Follow the checklist in [docs/adding_new_domain.md](docs/adding_new_domain.md). The labour and social economy domains are the templates.

---

## Known limitations

- **Employment in social sectors by region** comes only as one figure for NACE sections O to U (`nama_10r_3empers`). Education, health and social work are separate only in `lfsa_egan22d`, at national level.
- **Regions of other countries** are fetched for some Eurostat datasets but left out by dbt: outside Italy the platform holds national figures only.
- **Recent years can be estimates or incomplete.** In December 2026 every 2024 figure for Italian local units was flagged as estimated, and 21 of 30 countries had 2024 employment.
- **NUTS 2024** moved the boundaries of a few Italian units without changing their codes. Which ones has not been checked yet.
- **Provinces:** ISTAT publishes 105, with Bolzano and Trento as regions only. This is complete coverage, not a gap.
- **A schedule that stops altogether is not detected** by any check: the recency tests run inside the workflow.
- **The monthly labour force has no mart yet.** It is in `mart_labour`, latest edition only.
- **Gemini on the free tier** often answered HTTP 503 in testing (November 2026). The digest then tries the next model, and finally the template paragraph.

## Next steps

- Natural language query app: a Streamlit app that turns questions into SQL over `aiccon_marts`, checks table and column names before running it, and shows the SQL with the results. Before building it, check the Gemini API terms on apps used by people in the EEA (see `docs/decisions.md`).
- `mart_labour_force_monthly`.
