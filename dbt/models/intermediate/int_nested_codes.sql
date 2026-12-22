-- Which breakdown codes overlap with others in the same dataset. One row
-- per dataset, breakdown and harmonised code found in fact_social_economy:
--
--   is_nested   the code's parent (parent_code in breakdown_codes) is
--               published in the same dataset: 1_SPORT, because VOLON_ORG1_1
--               also has sector 1
--   has_nested  codes nested in this one are published in the same dataset:
--               sector 1 in VOLON_ORG1_1
--
-- Within one breakdown, leaving out is_nested gives the coarse categories
-- and leaving out has_nested the detailed ones; keeping both counts the
-- same people twice.
--
-- parent_code alone is not enough: ED0-1 and ED2 belong to ED0-2, which the
-- ISTAT surveys do not publish. A flag taken straight from the seed would
-- have users drop two categories that overlap with nothing.
--
-- Every breakdown is listed, so a parent_code added to the seed for another
-- one is picked up. A dataset is taken as a whole: a parent published in
-- one year only still marks its children in every year.
--
-- Reads the fact table rather than int_social_economy: the result is the
-- same, and the marts would otherwise run that view's joins again each time
-- they refer to this one.

{% set breakdowns = ['gender', 'age_group', 'education',
                     'volunteering_form', 'activity_type', 'years_active',
                     'labour_status', 'labour_status_b', 'household_size',
                     'econ_resources', 'municipality_type',
                     'multi_membership', 'org_sector', 'org_type',
                     'motivation', 'personal_impact'] %}

with published as (

    {% for b in breakdowns %}
    select distinct
        dataset_code,
        '{{ b }}'                       as breakdown,
        {{ b }}                         as code
    from {{ ref('fact_social_economy') }}
    where {{ b }} is not null
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

with_parent as (

    select
        p.dataset_code,
        p.breakdown,
        p.code,
        l.parent_code
    from published as p
    left join {{ ref('int_breakdown_labels') }} as l
        on  l.breakdown = p.breakdown
        and l.code      = p.code

),

parents as (

    select distinct dataset_code, breakdown, parent_code
    from with_parent
    where parent_code is not null

)

select
    c.dataset_code,
    c.breakdown,
    c.code,
    c.parent_code,
    parent.code is not null             as is_nested,
    child.parent_code is not null       as has_nested

from with_parent as c
left join published as parent
    on  parent.dataset_code = c.dataset_code
    and parent.breakdown    = c.breakdown
    and parent.code         = c.parent_code
left join parents as child
    on  child.dataset_code  = c.dataset_code
    and child.breakdown     = c.breakdown
    and child.parent_code   = c.code
