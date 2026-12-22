-- ISTAT publishes the same totals in several datasets (Italy, all ages, in
-- all six VOLON1 ones). is_main_row in the volunteering and association
-- marts keeps one of them, which is only harmless if they agree. Fails with
-- one row per cell and measure where the datasets give different values.
--
-- A warning: the values are ISTAT's, and a difference would call for a look
-- at the source (a dataset revised before another), not for a stopped build.

{{ config(severity='warn') }}

{% set marts = [
    ('mart_se_volunteering',
     ['year', 'nuts_code', 'gender', 'age_group', 'education',
      'volunteering_form', 'activity_type', 'years_active', 'labour_status',
      'household_size', 'econ_resources', 'municipality_type',
      'multi_membership', 'org_sector', 'org_type', 'motivation',
      'personal_impact'],
     ['volunteers_thousands', 'volunteers_rate_pct', 'volunteers_share_pct',
      'hours_total_thousands_4w', 'hours_average_4w',
      'org_volunteers_thousands', 'org_volunteers_share_pct']),
    ('mart_se_association',
     ['year', 'nuts_code', 'indicator_code', 'gender', 'age_group',
      'education', 'labour_status_b', 'municipality_type'],
     ['persons_per_100', 'persons_thousands']),
] %}

{% for mart, keys, measures in marts %}
{% set outer_loop = loop %}
{% for column in measures %}
select
    '{{ mart }}'                                    as mart,
    '{{ column }}'                                  as measure,
    to_json_string(struct({{ keys | join(', ') }})) as cell,
    string_agg(dataset_code, ', ')                  as datasets,
    min({{ column }})                               as min_value,
    max({{ column }})                               as max_value
from {{ ref(mart) }}
where {{ column }} is not null
group by {{ keys | join(', ') }}
having min({{ column }}) != max({{ column }})
{% if not (outer_loop.last and loop.last) %}union all{% endif %}
{% endfor %}
{% endfor %}
