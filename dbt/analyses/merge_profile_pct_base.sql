-- Merge fix (dbt refactor, step 6), seed review. What the volunteering
-- percentages are a percentage of. For each dataset, the breakdown that
-- defines it and each group of rows that differ only in that breakdown: the
-- value on the total row beside the sum over the categories (nested sector
-- codes left out).
--
-- Reading it: a rate in the population (as VOLON1_1 by age) has categories
-- of the same order as the total and summing to far more than 100. A
-- distribution among volunteers has a total row near 100 (or none) and
-- categories summing to about 100, or more when several answers are
-- allowed (motivation, impact, sector with multiple membership).
--
-- From dbt/ (dev target, so the source reads dev_raw):
--   uv run dbt show -s merge_profile_pct_base --limit 100 --output json

{% set dims = ['gender', 'age_group', 'education', 'labour_status',
               'volunteering_form', 'activity_type', 'years_active',
               'household_size', 'econ_resources', 'municipality_type',
               'multi_membership', 'org_sector', 'org_type', 'motivation',
               'personal_impact'] %}
{% set cases = [
    ('85_84_DF_DCSA_VOLON1_2', 'activity_type', '99'),
    ('85_84_DF_DCSA_VOLON1_3', 'years_active', 'TOTAL'),
    ('85_84_DF_DCSA_VOLON1_4', 'education', '99'),
    ('85_84_DF_DCSA_VOLON1_4', 'labour_status', '99'),
    ('85_84_DF_DCSA_VOLON1_5', 'household_size', 'TOT'),
    ('85_84_DF_DCSA_VOLON1_5', 'econ_resources', 'ALL'),
    ('85_171_DF_DCSA_VOLON_ORG1_1', 'org_sector', 'ALL'),
    ('85_171_DF_DCSA_VOLON_ORG1_2', 'org_type', 'ALL'),
    ('85_171_DF_DCSA_VOLON_ORG1_3', 'motivation', 'ALL'),
    ('85_171_DF_DCSA_VOLON_ORG1_4', 'personal_impact', 'ALL'),
] %}

with long as (

    {% for ds, b, total in cases %}
    select
        dataset_code,
        data_type,
        '{{ b }}'                                               as breakdown,
        {{ b }} = '{{ total }}'                                 as is_total_row,
        to_json_string(struct(
            period_label, territory_source_code,
            {% for d in dims if d != b %}{{ d }}{% if not loop.last %}, {% endif %}{% endfor %}
        ))                                                      as grp,
        value
    from {{ source('raw', 'raw_social_economy') }}
    where dataset_code = '{{ ds }}'
      and data_type in ('PGE15_UAPV', 'PGE15_UAGPV')
      and {{ b }} is not null
      and {{ b }} not in ('1_CULREC', '1_SPORT')
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

grouped as (

    select
        dataset_code, data_type, breakdown, grp,
        max(if(is_total_row, value, null))                      as total_value,
        sum(if(is_total_row, 0, value))                         as sum_categories,
        countif(not is_total_row)                               as n_categories,
        max(if(is_total_row, 0, value))                         as max_category
    from long
    group by dataset_code, data_type, breakdown, grp
    having countif(not is_total_row) > 1

)

select
    dataset_code,
    data_type,
    breakdown,
    count(*)                                                    as n_groups,
    max(n_categories)                                           as n_categories,
    round(min(total_value), 1)                                  as min_total_value,
    round(max(total_value), 1)                                  as max_total_value,
    round(min(sum_categories), 1)                               as min_sum_categories,
    round(max(sum_categories), 1)                               as max_sum_categories,
    round(max(max_category), 1)                                 as max_category_value

from grouped
group by dataset_code, data_type, breakdown
order by dataset_code, breakdown
