-- fact_labour flattened for PowerBI: every fact row, with the labels and
-- attributes of each dimension alongside the codes.
--
-- Every join is a LEFT JOIN on a key that is unique on the right-hand side
-- (tested on each dimension and on int_breakdown_labels). A left join can
-- never drop a fact row, and a unique key means it cannot duplicate one, so
-- this table has exactly the rows of fact_labour. The grain test in
-- _labour.yml checks the second half of that.
--
-- status is the provider's observation flag (status_flags seed for the
-- legend); edition and edition_date are set for FORZLVMENS1_1 only.

{% set breakdowns = ['gender', 'age_group', 'education', 'citizenship',
                     'adjustment', 'unemployment_duration'] %}

with fact as (

    select * from {{ ref('fact_labour') }}

),

labels as (

    select * from {{ ref('int_breakdown_labels') }}

)

select
    -- indicator
    f.indicator_code,
    ind.label_it                    as indicator_label_it,
    ind.label_en                    as indicator_label_en,

    -- measure and its status (legend in the status_flags seed)
    f.value,
    f.unit,
    f.status,

    -- time
    f.period_code,
    t.frequency,
    t.year,
    t.quarter,
    t.month,
    t.period_start,

    -- geography
    f.nuts_code,
    g.nuts_level,
    g.country_code,
    g.nuts_name_it,
    g.nuts_name_en,
    g.region_code,
    g.region_name,
    g.macro_area,
    g.is_aggregate,

    -- economic activity
    f.nace_code,
    nace.level                      as nace_level,
    nace.label_it                   as nace_label_it,
    nace.label_en                   as nace_label_en,

    -- breakdowns: harmonised code and its labels
    {% for b in breakdowns %}
    f.{{ b }},
    {{ b }}_lbl.label_it            as {{ b }}_label_it,
    {{ b }}_lbl.label_en            as {{ b }}_label_en,
    {% endfor %}

    -- flags
    f.is_total_gender,
    f.is_total_age_group,
    f.is_total_education,
    f.is_total_citizenship,
    f.is_total_adjustment,
    f.is_total_unemployment_duration,
    f.is_total_nace,
    f.is_headline,

    -- source and provenance
    f.dataset_code,
    f.provider,
    src.source_name,
    src.source_name_it,
    src.priority                    as source_priority,
    f.edition,
    f.edition_date,
    f.extracted_at

from fact as f
left join {{ ref('dim_indicator') }} as ind
    on ind.indicator_code = f.indicator_code
left join {{ ref('dim_time') }} as t
    on t.period_code = f.period_code
left join {{ ref('dim_geography') }} as g
    on g.nuts_code = f.nuts_code
left join {{ ref('dim_source') }} as src
    on src.dataset_code = f.dataset_code
left join {{ ref('nace_labels') }} as nace
    on nace.nace_code = f.nace_code
{% for b in breakdowns %}
left join labels as {{ b }}_lbl
    on  {{ b }}_lbl.breakdown = '{{ b }}'
    and {{ b }}_lbl.code      = f.{{ b }}
{% endfor %}
