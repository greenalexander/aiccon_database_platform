-- Merge fix (dbt refactor, step 6), seed review. Checks the parent codes in
-- breakdown_codes.csv against the data: for every group of rows that differ
-- only in a nested breakdown, the parent's value beside the sum of its
-- children's. Counts only (thousands of persons), where a sum is meaningful.
-- Nesting is right when sum_children equals parent_value up to rounding (ISTAT
-- rounds each figure to the thousand) in every group.
--
-- From dbt/, after uv run dbt seed (dev target, so the source reads dev_raw):
--   uv run dbt show -s merge_profile_nesting --limit 100 --output json

{% set dims = ['data_type', 'measure', 'gender', 'age_group', 'education',
               'labour_status', 'labour_status_b', 'volunteering_form',
               'activity_type', 'years_active', 'household_size',
               'econ_resources', 'municipality_type', 'multi_membership',
               'org_sector', 'org_type', 'motivation', 'personal_impact'] %}
{% set nested = ['org_sector', 'labour_status', 'labour_status_b'] %}

with long as (

    {% for b in nested %}
    select
        '{{ b }}'                                               as breakdown,
        dataset_code,
        {{ b }}                                                 as code,
        to_json_string(struct(
            period_label, territory_source_code,
            {% for d in dims if d != b %}{{ d }}{% if not loop.last %}, {% endif %}{% endfor %}
        ))                                                      as grp,
        value
    from {{ source('raw', 'raw_social_economy') }}
    where {{ b }} is not null
      and (unit_mult = '3' or measure = 'THV')
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

nesting as (

    select breakdown, source_code, parent_code
    from {{ ref('breakdown_codes') }}
    where provider = 'istat' and parent_code is not null

),

children as (

    select l.breakdown, l.dataset_code, l.grp, n.parent_code,
           sum(l.value) as sum_children, count(*) as n_children
    from long as l
    join nesting as n
        on n.breakdown = l.breakdown and n.source_code = l.code
    group by 1, 2, 3, 4

),

compared as (

    select c.*, p.value as parent_value
    from children as c
    left join long as p
        on  p.breakdown    = c.breakdown
        and p.dataset_code = c.dataset_code
        and p.grp          = c.grp
        and p.code         = c.parent_code

)

select
    breakdown,
    dataset_code,
    parent_code,
    count(*)                                                    as n_groups,
    countif(parent_value is null)                               as n_no_parent_row,
    min(n_children)                                             as min_children,
    max(n_children)                                             as max_children,
    round(max(abs(sum_children - parent_value)), 1)             as max_abs_diff,
    round(max(safe_divide(abs(sum_children - parent_value), parent_value)), 4) as max_rel_diff,
    round(avg(parent_value), 1)                                 as mean_parent_value

from compared
group by breakdown, dataset_code, parent_code
order by breakdown, dataset_code, parent_code
