-- Profiling raw_social_economy for the social-economy models (dbt refactor,
-- step 3). One row per dataset: providers, indicators, units and priority;
-- rows, and distinct descriptive keys (every column except the value and
-- provenance; equal to n_rows when no two rows describe the same cell);
-- years; territories; values; extraction dates.
--
-- raw_social_economy has no frequency or period-label column. The merge
-- stores time as an integer and turns a period it cannot read as a number
-- (2023-Q2, 2023-04) into NULL, so n_null_time counts sub-annual rows, if
-- any, that the merge could not keep.
--
-- From dbt/:
--   uv run dbt show -s se_profile_datasets --limit 500 --output json

{% set raw = source('raw', 'raw_social_economy') %}
{% set skip = ['value', 'priority', 'extracted_at', 'geo_unmatched', 'legal_form_unmatched'] %}
{% set key_columns = [] %}
{% if execute %}
    {% for c in adapter.get_columns_in_relation(raw) %}
        {% if c.name | lower not in skip %}
            {% do key_columns.append(adapter.quote(c.name)) %}
        {% endif %}
    {% endfor %}
{% endif %}

select
    dataset_code,
    string_agg(distinct source_id)                              as providers,
    string_agg(distinct indicator_code)                         as indicators,
    string_agg(distinct unit)                                   as units,
    string_agg(distinct cast(priority as string))               as priorities,
    count(*)                                                    as n_rows,
    {% if key_columns %}
    count(distinct to_json_string(struct({{ key_columns | join(', ') }}))) as n_distinct_keys,
    {% else %}
    cast(null as int64)                                         as n_distinct_keys,
    {% endif %}
    countif(time is null)                                       as n_null_time,
    string_agg(distinct cast(time as string), ',' order by cast(time as string)) as years,
    count(distinct nullif(trim(nuts_code), ''))                 as n_territories,
    countif(nullif(trim(nuts_code), '') is null)                as n_no_territory,
    countif(value is null)                                      as n_null_value,
    countif(value < 0)                                          as n_negative_value,
    min(value)                                                  as min_value,
    max(value)                                                  as max_value,
    countif(safe_cast(extracted_at as timestamp) is null)       as n_bad_extracted_at,
    min(safe_cast(extracted_at as timestamp))                   as first_extracted_at,
    max(safe_cast(extracted_at as timestamp))                   as last_extracted_at

from {{ raw }}
group by dataset_code
order by dataset_code
