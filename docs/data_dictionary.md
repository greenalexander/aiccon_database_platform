# Data dictionary: a reader's guide

What the tables in BigQuery's `aiccon_marts` dataset contain, which one to use for which question, which filters each needs, and what must never be added up.

This guide does not define every column. Column definitions are kept in one place, beside the SQL that builds each table: [`_core.yml`](../dbt/models/marts/core/_core.yml) for the dimensions, [`_labour.yml`](../dbt/models/marts/labour/_labour.yml) for labour and [`_social_economy.yml`](../dbt/models/marts/social_economy/_social_economy.yml) for the social economy.

Coverage, row counts and flags below describe the December 2026 extraction. Periods move forward with each monthly run; the monthly digest says which.

---

## Which table to use

| Question | Table | Keep |
|---|---|---|
| Employment, unemployment, inactivity or NEET rates in Italy, its regions or provinces | `mart_labour_rates_regional` | one `indicator_code`, one `gender`, one `nuts_level` |
| The same rates across countries, by education or citizenship, by quarter, or employment by economic activity | `mart_labour` | one `frequency`, one `dataset_code`, then `is_headline`, or one `age_group` and the totals |
| Employment in public administration, education, health and other services, by country | `mart_se_employment_eu` | nothing further, one row per country and year |
| Local units in education, health, social care and personal services, by Italian region | `mart_se_local_units_regional` | one `nuts_level` |
| Volunteering in Italy, 2013 and 2023 | `mart_se_volunteering` | `is_main_row`, then the totals of every breakdown not shown |
| Taking part in associations in Italy, yearly from 2010 | `mart_se_association` | `is_main_row`, one `indicator_code`, one `age_group`, then the totals |

These six tables carry their own labels, so they can be used without joining anything. The two fact tables and the dimensions are for analysis that the marts do not cover. For PowerBI, `dim_geography` and `status_legend` are also worth loading.

## Rules that hold everywhere

**Rates, shares and averages are never added or averaged**, across territories, breakdowns or periods. In PowerBI, set the default summarisation of those columns to none, because it otherwise sums them. The [units](#units) table says which units can be added.

**Never add across territorial levels.** Italy, its groups of regions, its regions and its provinces are all rows of the same table. Filter on one `nuts_level`. Three aggregates overlap other territories and have a NULL level, so that such a filter leaves them out: Nord, Mezzogiorno and Trentino-Alto Adige (`is_aggregate` is true).

**Totals are rows, not sums to be computed.** A breakdown at its total has the code `T` for gender and `TOTAL` for the others. NULL means that the dataset has no such breakdown, except for `municipality_type`, where NULL is the total. Every breakdown except age has a usable `is_total_<breakdown>` column, true in both cases.

**No age band counts as a total.** Bands nest and overlap (Y15-64 contains Y15-24), so choose one `age_group`, or use `is_headline` in the labour tables and `is_all_ages` in the two survey marts.

**The same figure can appear in several datasets.** Three ISTAT datasets publish the regional unemployment rate, and six volunteering datasets publish the national total. Choose one `dataset_code`, or keep `is_main_row` true in the two survey marts.

**Look at `status` before commenting on a figure.** It carries the provider's own warning: provisional, estimated, break in series, low reliability. See [status flags](#status-flags).

---

## The marts

### `mart_labour_rates_regional`

One row per territory, year, indicator and gender: ISTAT's annual headline rates for Italy, 10,410 rows. Each indicator comes from one dataset and has one age band.

| Indicator | Dataset | Age band | Years | Most detailed level |
|---|---|---|---|---|
| `employment_rate` | `150_915_DF_DCCV_TAXOCCU1_5` | 15 to 64 | 2015 to 2025 | provinces |
| `unemployment_rate` | `151_914_DF_DCCV_TAXDISOCCU1_8` | 15 to 74 | 2015 to 2025 | provinces |
| `inactivity_rate` | `152_913_DF_DCCV_TAXINATT1_5` | 15 to 64 | 2015 to 2025 | provinces |
| `neet_rate` | `172_931_DF_DCCV_NEET1_11` | 15 to 29 | 2018 to 2025 | regions |

Regions and provinces start in 2018. From 2015 to 2017 there are only Italy, Nord-Ovest, Nord-Est, Centro, Nord and Mezzogiorno. A regional line chart that starts in 2015 is therefore empty for three years, not zero.

There are 105 provinces, and that is complete. ISTAT publishes Bolzano and Trento as regions (NUTS2) only. It also publishes Mezzogiorno but not Sud and Isole, so a map at `nuts_level` 1 has no south.

Keep `gender = 'T'` for the overall rate.

### `mart_labour`

One row per observation, every labour dataset from ISTAT and Eurostat at every frequency: 456,147 rows. It has exactly the rows of `fact_labour`, with labels.

Choose in this order. First `frequency` (`A`, `Q` or `M`), because annual, quarterly and monthly figures sit side by side. Then `dataset_code`, because sources overlap. Then either `is_headline`, for one figure per territory and period, or one `age_group` together with the `is_total_*` columns of every breakdown you are not showing. Do not use `is_total_age_group`: it is false on every row.

`is_headline` is unique within a dataset, not across datasets. Five datasets have a headline unemployment rate: `TAXDISOCCU1_5`, `1_6` and `1_8` from ISTAT, `lfst_r_lfu3rt` and `lfst_r_lfur2gan` from Eurostat. To compare countries use `lfst_r_lfu3rt`, Italy included. `labour_force` and `n_employed` have no headline band and are never `is_headline`.

Employment by economic activity is in `lfsa_egan22d` only: NACE divisions and a `TOTAL`, national figures. Add divisions only after leaving `TOTAL` out.

The monthly labour force (`FORZLVMENS1_1`) is national and not seasonally adjusted, so compare a month with the same month of another year.

### `mart_se_employment_eu`

One row per country and year: employed persons in NACE sections O to U, thousands, from Eurostat `nama_10r_3empers`, 109 rows. Italy comes from Eurostat here like every other country, so that all figures share one source.

Sections O to U are public administration, education, health, arts, other services, households as employers and international organisations. They are wider than the social economy, so this is context for it, not a measure of it.

Countries drop out in recent years, so a sum or ranking over all countries is not comparable between years:

| Year | Countries | Of which provisional |
|---|---|---|
| 2021 | 30 | 0 |
| 2022 | 29 | 1 |
| 2023 | 29 | 5 |
| 2024 | 21 | 8 |

### `mart_se_local_units_regional`

One row per territory, year and NACE division: number of local units in Italy, 2021 to 2024, from Eurostat `sbs_r_nuts2021`, 540 rows. The divisions are P85 (education), Q86 (health), Q87 (residential care), Q88 (social work without accommodation) and S96 (other personal services).

**Every 2024 figure is an estimate** (`status` is `e`), in every territory and division. Say so when showing 2024, and be careful with changes from 2023.

These are local units of every kind, not third-sector organisations: the dataset has no legal form. Membership organisations (S94) are not in it. Regions can be added within one division and year. The five divisions together are not a standard aggregate, so the table gives no total for them.

### `mart_se_volunteering`

One row per dataset, year, territory and combination of breakdowns: ISTAT's survey on volunteering (Indagine sul volontariato), 2013 and 2023, 921 rows. ISTAT considers the two years comparable. Each measure is a column:

| Column | What it is | People covered |
|---|---|---|
| `volunteers_rate_pct` | volunteers per 100 people with the same characteristics | everyone aged 15 and over |
| `volunteers_thousands` | volunteers, thousands | everyone aged 15 and over |
| `volunteers_share_pct` | share of volunteers, by activity type or years active only | volunteers |
| `hours_total_thousands_4w` | hours volunteered in the past four weeks, thousands | volunteers |
| `hours_average_4w` | hours per volunteer in the past four weeks | volunteers |
| `org_volunteers_thousands` | volunteers through a group or organisation, thousands | organised volunteers |
| `org_volunteers_share_pct` | share of them, by sector, type of organisation, motivation or impact | organised volunteers |

To get one figure, keep `is_main_row` true, choose a `volunteering_form`, a `gender` and an age (`is_all_ages` for everyone), and keep `is_total_*` true for every breakdown you are not showing. For Italy as a whole that includes `is_total_municipality_type`, because rows by type of municipality also have Italy as their territory.

The `org_volunteers_*` columns are filled on separate rows, from the `VOLON_ORG1` datasets, where `volunteering_form` and age are NULL. Each of those datasets has one breakdown besides sex. The ones by sector and by motivation have no total row, and the other two have one for 2023 only.

**There is no total number of volunteers.** ISTAT publishes thousands for direct and for organised volunteering, not for the two together, and they cannot be added because one person can do both. Use the rate for the total. Hours do add up across the two forms. For Italy:

| Year | Form | Rate, % | Thousands | Hours in four weeks, thousands |
|---|---|---|---|---|
| 2013 | Direct (`DIRVOL`) | 5.8 | 3,016 | 48,236 |
| 2013 | Organised (`ORGVOL`) | 7.9 | 4,123 | 77,053 |
| 2013 | Total (`TOTAL`) | 12.7 | not published | 125,289 |
| 2023 | Direct (`DIRVOL`) | 4.9 | 2,526 | 27,692 |
| 2023 | Organised (`ORGVOL`) | 6.2 | 3,175 | 56,585 |
| 2023 | Total (`TOTAL`) | 9.1 | not published | 84,276 |

Three percentages, three bases: do not put `volunteers_rate_pct`, `volunteers_share_pct` and `org_volunteers_share_pct` on one axis. Shares by motivation and by impact add to more than 100, because several answers were allowed. Hours by activity type and by years active are published for both sexes together only.

### `mart_se_association`

One row per dataset, year, territory, activity and combination of breakdowns: ISTAT's yearly survey Aspetti della vita quotidiana, 2010 to 2025, 17,163 rows. `persons_per_100` is the rate among people with the same characteristics, `persons_thousands` the number of people.

`indicator_code` is one of six activities done in the last 12 months: unpaid work for voluntary associations, unpaid work for other associations, meetings of cultural or recreational associations, meetings of environmental, civil rights or peace associations, unpaid work for a trade union, and donations to an association. One person can do several, so activities are never added. They are activities, not membership: this is not a membership rate.

To get one figure, keep `is_main_row` true, choose an activity, a gender and one `age_group`, and keep `is_total_*` true for every breakdown you are not showing. For everyone use `Y_GE14` (14 and over). `is_all_ages` is also true for `Y_GE15`, the base of the dataset by labour status, which is a different population: keep one of the two, and use `Y_GE15` when showing labour status.

Ten cells have thousands and no rate, and 34 a rate and no thousands. The cause is not known.

### Overlapping categories: `is_nested` and `has_nested`

In the two survey marts some categories contain others. Labour status 1 (employed) contains 1A to 1D, labour status 11 (not employed) contains 12 and 4 to 7, and sector 1 (culture, sport and recreation) contains `1_CULREC` and `1_SPORT`. Showing all of them counts the same people twice. Keep `is_nested` false for the broad categories, or `has_nested` false for the detailed ones.

---

## Facts and dimensions

`fact_labour` and `fact_social_economy` hold one observation per row with codes and no labels: one `value`, its `unit`, its `status`. The marts are built from them. Go to `fact_social_economy` for what its marts leave out: employment in sections O to U for Italian regions and provinces, and local units in other countries.

| Table | One row per | Joins to the facts on |
|---|---|---|
| `dim_geography` | territory: Italy at every level, other countries national only | `nuts_code` |
| `dim_time` | year, quarter and month from 1990 to 2035 | `period_code` |
| `dim_indicator` | indicator | `indicator_code` |
| `dim_source` | dataset | `dataset_code` |
| `status_legend` | provider and flag | nothing: a legend to read |

Codes are the keys: there are no numeric keys, and a code means the same in every table. Do not relate `status_legend` to other tables. Eurostat combines letters (`bdu`), and PowerBI ignores upper and lower case, so Eurostat's `p` and ISTAT's `P` would become one key.

---

## Datasets

Years and frequencies are those held, not everything the provider publishes. The start is our choice in the fetch code: Eurostat from 2021, ISTAT labour from 2015 (NEET from 2018, the earliest available), volunteering from 2013 and associationism from 2010.

### Labour

| Dataset | Content | Periods | Territory | Breakdowns besides sex and age |
|---|---|---|---|---|
| `150_873_DF_DCCV_FORZLVMENS1_1` | labour force, thousands | monthly, 2015-01 to 2026-10 | Italy | none |
| `150_915_DF_DCCV_TAXOCCU1_5` | employment rate | annual and quarterly, 2015 to 2026-Q3 | Italy to provinces | none |
| `151_914_DF_DCCV_TAXDISOCCU1_8` | unemployment rate | as above | Italy to provinces | none |
| `151_914_DF_DCCV_TAXDISOCCU1_6` | unemployment rate | as above | Italy to regions | education |
| `151_914_DF_DCCV_TAXDISOCCU1_5` | unemployment rate, detailed ages | as above | Italy to regions | none |
| `152_913_DF_DCCV_TAXINATT1_5` | inactivity rate | as above | Italy to provinces | none |
| `172_931_DF_DCCV_NEET1_11` | NEET rate | annual and quarterly, 2018 to 2026-Q3 | Italy to regions | none |
| `172_931_DF_DCCV_NEET1_9` | NEET rate | as above | Italy and groups of regions | citizenship |
| `lfsa_egan22d` | employed persons, thousands | annual, 2021 to 2025 | countries | NACE division |
| `lfst_r_lfu3rt` | unemployment rate | annual, 2021 to 2025 | countries, Italy to regions | education |
| `lfst_r_lfur2gan` | unemployment rate | annual, 2021 to 2025 | countries, Italy to regions | citizenship |
| `lfst_r_lfe2emprtn` | employment rate | annual, 2021 to 2025 | countries, Italy to regions | education, citizenship |

### Social economy

| Dataset | Content | Years | Territory | Breakdowns |
|---|---|---|---|---|
| `85_84_DF_DCSA_VOLON1_1` | volunteers and hours | 2013, 2023 | Italy | form, sex, age |
| `85_84_DF_DCSA_VOLON1_2` | as above | 2013, 2023 | Italy | form, sex, activity type |
| `85_84_DF_DCSA_VOLON1_3` | as above | 2013, 2023 | Italy | form, sex, years active |
| `85_84_DF_DCSA_VOLON1_4` | as above | 2013, 2023 | Italy | form, education, labour status |
| `85_84_DF_DCSA_VOLON1_5` | as above | 2013, 2023 | Italy | form, household size, economic resources |
| `85_84_DF_DCSA_VOLON1_6` | as above | 2013, 2023 | Italy to regions | form, type of municipality |
| `85_171_DF_DCSA_VOLON_ORG1_1` | organised volunteers | 2013, 2023 | Italy | sex, sector of the organisation |
| `85_171_DF_DCSA_VOLON_ORG1_2` | as above | 2013, 2023 | Italy | sex, type of organisation |
| `85_171_DF_DCSA_VOLON_ORG1_3` | as above | 2013, 2023 | Italy | sex, motivation |
| `85_171_DF_DCSA_VOLON_ORG1_4` | as above | 2013, 2023 | Italy | sex, personal impact |
| `83_63_DF_DCCV_AVQ_PERSONE_129` | six association activities | yearly, 2010 to 2025 | Italy | sex, age |
| `83_63_DF_DCCV_AVQ_PERSONE_130` | as above | yearly, 2010 to 2025 | Italy | sex, age, education |
| `83_63_DF_DCCV_AVQ_PERSONE_131` | as above, aged 15 and over | yearly, 2010 to 2025 | Italy | sex, labour status |
| `83_63_DF_DCCV_AVQ_PERSONE_132` | as above | yearly, 2010 to 2025 | Italy to regions | type of municipality |
| `nama_10r_3empers` | employed persons, NACE O to U, thousands | yearly, 2021 to 2024 | countries, Italy to provinces | none |
| `sbs_r_nuts2021` | local units | yearly, 2021 to 2024 | countries, Italy to regions | NACE division |

Nothing from RUNTS, the Registro Imprese, Agenzia delle Entrate or ISTAT's census of non-profit institutions is loaded, so no table counts third-sector organisations.

---

## Reference lists

### Indicators

| `indicator_code` | Meaning | Units |
|---|---|---|
| `labour_force` | employed and unemployed people aged 15 and over | `thousands_persons` |
| `n_employed` | employed persons | `thousands_persons` |
| `employment_rate` | employed people per 100 people of the same age | `percentage` |
| `unemployment_rate` | unemployed people per 100 in the labour force | `percentage` |
| `inactivity_rate` | people outside the labour force per 100 people of the same age | `percentage` |
| `neet_rate` | young people not in employment, education or training, per 100 | `percentage` |
| `n_local_units` | local units | `count` |
| `volunteers` | people who volunteered | `thousands_persons`, `percentage`, `percentage_of_volunteers` |
| `volunteer_hours` | hours volunteered in the past four weeks | `thousands_hours_4w`, `hours_per_volunteer_4w` |
| `org_volunteers` | people who volunteered through a group or organisation | `thousands_persons`, `percentage_of_org_volunteers` |
| `assoc_volunteer_work` | unpaid work for voluntary associations | `per_100_persons`, `thousands_persons` |
| `assoc_other_unpaid_work` | unpaid work for other associations | `per_100_persons`, `thousands_persons` |
| `assoc_cultural_meetings` | meetings of cultural, recreational or other associations | `per_100_persons`, `thousands_persons` |
| `assoc_civic_meetings` | meetings of environmental, civil rights or peace associations | `per_100_persons`, `thousands_persons` |
| `union_unpaid_work` | unpaid work for a trade union | `per_100_persons`, `thousands_persons` |
| `assoc_donations` | donations to an association | `per_100_persons`, `thousands_persons` |

Labels in both languages and notes on sources are in [`indicators.csv`](../dbt/seeds/indicators.csv), loaded as `dim_indicator`.

### Units

In the facts and in `mart_labour` the unit is a column. In the two survey marts it is part of the column's name.

| `unit` | Meaning | Can rows be added? |
|---|---|---|
| `thousands_persons` | thousands of people | yes, across categories that do not overlap |
| `count` | number of local units | yes, across territories of one level |
| `thousands_hours_4w` | thousands of hours in the past four weeks | yes, across volunteering forms too |
| `percentage` | per 100 people in the indicator's population | no |
| `per_100_persons` | per 100 people with the same characteristics | no |
| `percentage_of_volunteers` | share of volunteers | no |
| `percentage_of_org_volunteers` | share of volunteers through a group or organisation | no |
| `hours_per_volunteer_4w` | average hours per volunteer in the past four weeks | no |

Sums of published figures can differ slightly from the published total, because ISTAT rounds each figure.

### Breakdowns

| Breakdown | Codes | Total |
|---|---|---|
| `gender` | `M`, `F` | `T` |
| `age_group` | bands such as `Y15-24`, `Y_GE15` for 15 and over | none |
| `education` | `ED0-2`, `ED3_4`, `ED5-8` in labour; `ED0-1`, `ED2`, `ED3_4`, `ED5-8` in the surveys | `TOTAL` |
| `citizenship` | `NAT` (nationals), `FOR` (foreign citizens) | `TOTAL` |
| `adjustment` | `NSA` (not seasonally or calendar adjusted), the only one loaded | counted as the total |
| `unemployment_duration` | none loaded | `TOTAL` |
| `nace_code` | NACE Rev. 2 divisions; `O-U` in `nama_10r_3empers` | `TOTAL`, in `lfsa_egan22d` only |
| `volunteering_form` | `DIRVOL` (direct), `ORGVOL` (organised) | `TOTAL` |
| `activity_type`, `years_active`, `labour_status`, `labour_status_b`, `household_size`, `econ_resources`, `org_sector`, `org_type`, `motivation`, `personal_impact` | ISTAT's codes | `TOTAL` |
| `municipality_type` | ISTAT's codes | NULL |
| `multi_membership` | none published | `TOTAL` |

Gender, age, education and citizenship have the same codes for both providers. ISTAT's education levels were matched to Eurostat's by their descriptions, not through an official concordance. Every code, its labels and its total are in [`breakdown_codes.csv`](../dbt/seeds/breakdown_codes.csv); the marts carry the labels beside the codes.

`personal_impact` has a code `NA`, which means "more disadvantages than advantages". Some tools, pandas among them, read it as a missing value.

### Status flags

NULL means a normal value. These are the flags present in December 2026:

| Provider | Flag | Meaning | Where |
|---|---|---|---|
| Eurostat | `b` | break in series | the four labour datasets, every 2021 figure and some in 2023 and 2024; `sbs_r_nuts2021`, 2021, some territories outside Italy |
| Eurostat | `d` | definition differs | the four labour datasets |
| Eurostat | `u` | low reliability | the four labour datasets |
| Eurostat | `p` | provisional | `nama_10r_3empers`, from 2022 |
| Eurostat | `e` | estimated | `sbs_r_nuts2021`, 2024 |
| ISTAT | `p` | provisional | `FORZLVMENS1_1`, the latest months |

Eurostat combines letters: `bdu` is a break, a different definition and low reliability together. The full list, in both languages, is in `status_legend`.

---

## Caveats

**Small cells are imprecise.** Provincial rates and rates by sex, age, education or citizenship rest on few interviews and can reach exactly 0 or 100: Crotone has an inactivity rate of 100 among women aged 15 to 24 in 2020. ISTAT does not flag these cells. Do not rank provinces on small differences.

**Eurostat's labour series start at a break.** Every 2021 figure in the four Eurostat labour datasets is flagged as a break in series, so they should not be joined to earlier years taken from elsewhere.

**Surveys, not registers.** Everything about volunteering, associations and the labour market comes from sample surveys. The tables hold no confidence intervals, because the APIs give none.

**Two sources for Italy.** For Italy's headline employment rate, ISTAT and Eurostat agreed within rounding when compared in November 2026 (125 pairs of territory and year, largest difference 0.05 points). The other rates were not compared. The marts about Italy use ISTAT, which goes down to provinces, and comparisons between countries use Eurostat for every country, Italy included. Do not mix the two in one chart.

**NUTS changes.** The Italian codes are valid in both NUTS 2021 and NUTS 2024, but the 2024 revision moved the boundaries of a few Italian units without changing their codes. Which ones has not been checked yet, so a small step in a regional or provincial series around 2024 may be a change of boundary.

**Sections O to U cannot be split by region.** `nama_10r_3empers` is fetched for sections O to U as one figure. For education, health and social work separately, use `lfsa_egan22d`, national figures only.
