# Source log

Notes on every data source: how it is requested, what to know about it, and what has happened to it. Add a line to the [log](#log) when a source changes its codes, its coverage or its behaviour.

What each dataset contains, and the periods held, is in the [data dictionary](data_dictionary.md#datasets). This file does not repeat it.

**When was a dataset last fetched?** That is recorded automatically, so it is not kept here:

- the monthly digest lists the datasets that were updated and those that were not;
- `extracted_at` on every row of the facts and marts is the time of the request;
- `aiccon_raw.load_log` has one line for each load of a domain, with the file it came from;
- beside each raw file in the bucket, a `_manifest.json` holds its row count and time.

---

## Eurostat

**Address**: `https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data`

Every request asks for all years from 2021 (`sinceTimePeriod`), so new years arrive without a change in the code. Responses that are too large are refused with HTTP 413, which is why each request is split by one dimension. Observation flags are read from the response and kept.

### Labour (`ingestion/api_sources/labour/eurostat_labour.py`)

| Dataset | Content | How it is requested |
|---|---|---|
| `lfsa_egan22d` | employed persons by NACE division | unit `THS_PER`; all divisions and `TOTAL`, in groups of sections; the dataset has no section totals |
| `lfst_r_lfu3rt` | unemployment rate by education | unit `PC`; split by education level |
| `lfst_r_lfur2gan` | unemployment rate by citizenship | unit `PC`; split by citizenship |
| `lfst_r_lfe2emprtn` | employment rate by education and citizenship | unit `PC`; split by education level; age not filtered, and the response holds four age bands (15-64, 20-64, 25-54, 55-64) |

For the last three the fetch keeps national figures for every country and every level for Italy.

### Social economy (`ingestion/api_sources/social_economy/eurostat.py`)

| Dataset | Content | How it is requested |
|---|---|---|
| `nama_10r_3empers` | employment, NACE sections O to U | `wstatus` `EMP`, unit `THS`, `nace_r2` `O-U` |
| `sbs_r_nuts2021` | local units | `indic_sbs` `LOC_NR`; divisions P85, Q86, Q87, Q88, S96, one at a time; S94 is not in the dataset |

Regions of other countries are fetched too, and dbt leaves them out.

**Tried and abandoned**: `soc_econ_emp`, the pilot satellite account for the social economy, answered 404. `bd_enace2_r3` answered 413 even when split by NACE code, and was replaced by `sbs_r_nuts2021`.

---

## ISTAT

**Address**: `https://esploradati.istat.it/SDMXWS/rest` (the older `sdmx.istat.it` is not used)

Files are requested as CSV and read entirely as text, so that codes keep their exact form. ISTAT allows 5 queries per minute per address and blocks for one to two days those that exceed it. Requests are therefore 13 seconds apart. The service has outages of hours to a day, when every dataset answers HTTP 500.

To find a dataset, browse `https://esploradati.istat.it` by theme. The number at the start of a code (`85_`, `83_`) is the survey's. Codes can change when ISTAT publishes a new edition of a survey.

### Labour force survey (`ingestion/api_sources/labour/istat_labour.py`)

Requested from 2015, and the two NEET datasets from 2018, the earliest available. The start year is ours: the code notes that several of these series begin in 2004. Regions and provinces start in 2018 in what ISTAT returns.

| Dataset | Content | Notes |
|---|---|---|
| `150_873_DF_DCCV_FORZLVMENS1_1` | labour force, monthly | only raw data kept (`ADJUSTMENT` `N`). Every response holds all published editions, 59 in December 2026, each a full series; dbt keeps the latest for each month |
| `150_915_DF_DCCV_TAXOCCU1_5` | employment rate | provinces |
| `151_914_DF_DCCV_TAXDISOCCU1_8` | unemployment rate | provinces |
| `151_914_DF_DCCV_TAXDISOCCU1_6` | unemployment rate by education | regions; same totals as `TAXDISOCCU1_8` |
| `151_914_DF_DCCV_TAXDISOCCU1_5` | unemployment rate by detailed age | regions; same totals as `TAXDISOCCU1_8` |
| `152_913_DF_DCCV_TAXINATT1_5` | inactivity rate | provinces |
| `172_931_DF_DCCV_NEET1_11` | NEET rate | regions |
| `172_931_DF_DCCV_NEET1_9` | NEET rate by citizenship | Italy and groups of regions; same totals as `NEET1_11` |

Bolzano and Trento are published as regions only. Mezzogiorno is published, Sud and Isole are not.

### Volunteering (`ingestion/api_sources/social_economy/istat.py`)

Indagine sul volontariato, published in February 2026, requested from 2013. ISTAT's metadata declare 2013 to 2023, and the data hold those two years only.

| Dataset | Content | Notes |
|---|---|---|
| `85_84_DF_DCSA_VOLON1_1` | by sex, age and form | |
| `85_84_DF_DCSA_VOLON1_2` | by activity type | percentages change base: the total row is a rate in the population, the others are shares of volunteers |
| `85_84_DF_DCSA_VOLON1_3` | by years active | as above |
| `85_84_DF_DCSA_VOLON1_4` | by education and labour status | |
| `85_84_DF_DCSA_VOLON1_5` | by household size and economic resources | |
| `85_84_DF_DCSA_VOLON1_6` | by region and type of municipality | `REF_AREA` mixes territories and municipality types |
| `85_171_DF_DCSA_VOLON_ORG1_1` | organised volunteering by sector | no total row |
| `85_171_DF_DCSA_VOLON_ORG1_2` | by type of organisation | five broad types; they do not identify ODV or APS. Total row for 2023 only |
| `85_171_DF_DCSA_VOLON_ORG1_3` | by motivation | no total row |
| `85_171_DF_DCSA_VOLON_ORG1_4` | by personal impact | the code `NA` is an answer. Total row for 2023 only |

Each `VOLON1` dataset holds four measures: volunteers in thousands (`PGE15_UAAV`), as a percentage (`PGE15_UAPV`), total hours in the past four weeks (`HUA_15`) and average hours per volunteer (`HAUA_15`). Each `VOLON_ORG1` dataset holds two: thousands (`PGE15_UAGAV`) and percentage (`PGE15_UAGPV`). ISTAT declares the multiplier for the thousands of people but not for the hours.

### Associationism (`ingestion/api_sources/social_economy/istat.py`)

Aspetti della vita quotidiana, yearly, requested from 2010. ISTAT's metadata declare data from 2001.

| Dataset | Content | Notes |
|---|---|---|
| `83_63_DF_DCCV_AVQ_PERSONE_129` | by age | |
| `83_63_DF_DCCV_AVQ_PERSONE_130` | by age and education | |
| `83_63_DF_DCCV_AVQ_PERSONE_131` | by labour status | people aged 15 and over; the others cover 14 and over |
| `83_63_DF_DCCV_AVQ_PERSONE_132` | by region and type of municipality | `REF_AREA` mixes territories and municipality types |

Each holds six activities in two measures, per 100 people (`HSC`) and thousands (`THV`). They measure activities in the last 12 months, not membership.

---

## Manual sources

None has been downloaded or loaded. Files would go in `ingestion/manual_sources/{source}/`, which Git ignores, with a line here for each download: date, file, address, notes. The addresses below were noted in May 2026 and have not been checked since.

| Source | Content | Address |
|---|---|---|
| RUNTS | register of third-sector entities | https://www.lavoro.gov.it/temi-e-priorita/Terzo-settore-e-responsabilita-sociale-delle-imprese/focus-on/Registro-unico-nazionale-del-Terzo-settore |
| Registro Imprese (Camere di Commercio) | register of cooperatives | https://www.infocamere.it |
| Agenzia delle Entrate | tax data on third-sector entities | https://www.agenziaentrate.gov.it/portale/web/guest/schede/agevolazioni/enti-del-terzo-settore |

---

## Monthly checklist

```
[ ] On the 2nd, check that the scheduled run took place (Actions, "Monthly pipeline").
    If not, start it by hand: stage all, domain all, digest ticked.
[ ] If it failed, read the run's Summary page and the README, "When a run fails".
[ ] Read the digest: datasets not updated, and new periods.
[ ] If ISTAT was down, run again with the digest ticked once it answers.
[ ] Read the warnings under "dbt build" on the Summary page.
[ ] Refresh the PowerBI report.
[ ] Add a line to the log below if a source has changed.
```

---

## Log

| Date | Source | What happened |
|---|---|---|
| 2026-05 | Eurostat | `bd_enace2_r3` replaced by `sbs_r_nuts2021` |
| 2026-10 | ISTAT | several outages of the SDMX service, one on 26 October |
| 2026-12-21 | Eurostat | fetched from 2021 onwards instead of a fixed list of years. Montenegro and Ukraine appeared and were added to `countries.csv` |
| 2026-12-21 | Eurostat | `lfsa_egan22d` no longer fetched for the social economy; it is in the labour domain |
| 2026-12-21 | ISTAT | volunteering fetched from 2013 instead of 2015, which adds the 2013 survey |
| 2026-12-21 | ISTAT | files read as text, every dimension and flag kept |
| 2027-01-01 | ISTAT | outage: all 22 datasets answered HTTP 500. The December files were used; the 6 Eurostat datasets were updated |
