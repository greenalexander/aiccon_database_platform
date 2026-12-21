-- Profiling raw_social_economy (dbt refactor, step 3). One row per column:
-- its BigQuery type, rows with a value, rows with a non-blank value, and
-- the datasets that fill it. The merge writes every column of its output
-- schema for every dataset, so a column that no dataset fills arrives with
-- no values at all (the handover records these as INT64).
--
-- From dbt/:
--   uv run dbt show -s se_profile_columns --limit 500 --output json

{% set raw = source('raw', 'raw_social_economy') %}
{% set columns = adapter.get_columns_in_relation(raw) if execute else [] %}

select * from (
{% for c in columns %}
    {% set filled = "nullif(trim(cast(" ~ adapter.quote(c.name) ~ " as string)), '') is not null" %}
    select
        {{ loop.index }}                                            as position,
        '{{ c.name }}'                                              as column_name,
        '{{ c.dtype }}'                                             as data_type,
        countif({{ adapter.quote(c.name) }} is not null)            as n_not_null,
        countif({{ filled }})                                       as n_not_blank,
        count(distinct if({{ filled }}, dataset_code, null))        as n_datasets,
        string_agg(distinct if({{ filled }}, dataset_code, null), ', ') as datasets
    from {{ raw }}
    {% if not loop.last %}union all{% endif %}
{% endfor %}
)
order by position
