-- Participation in associations in Italy, yearly from 2010 (ISTAT, Aspetti
-- della vita quotidiana, AVQ_PERSONE_129 to 132): people who did each of
-- six activities in the last 12 months (decision D3), as a rate and in
-- thousands side by side (D2). One row per dataset, year, territory,
-- activity and combination of breakdowns; each value column has its own
-- _status column (P7), empty in every row in December 2026.
--
--   persons_per_100     per 100 people with the same characteristics
--   persons_thousands   thousands
-- A few cells have only one of the two (December 2026: 34 rows without
-- thousands, 10 without the rate), and the other is NULL.
--
-- The activities overlap (one person can do several), so they must not be
-- added. They are activities, not membership of an association.
--
-- Which rows to use:
--   is_main_row   The same totals are published in several datasets (Italy,
--                 14 and over, in three of the four). True on one row per
--                 distinct cell. Keep it true unless a visual is filtered
--                 to a single dataset.
--   is_nested, has_nested   Overlapping codes (labour status B 1 = 1A to
--                 1D). Leave out is_nested for the coarse categories,
--                 has_nested for the detailed ones (int_nested_codes).
--   is_all_ages   The whole survey population: 14 and over, or 15 and over
--                 in AVQ_PERSONE_131 (P2: the base is in age_group). The
--                 two bases are different cells, so choose one age_group.
--                 No age band counts as a total in breakdown_codes, so
--                 there is no is_total_age_group here.
--
-- Municipality types (AVQ_PERSONE_132) have Italy as their territory (D5):
-- for Italy itself keep is_total_municipality_type. Only the breakdowns
-- this survey has are carried.

{% set breakdowns = ['gender', 'age_group', 'education', 'labour_status_b',
                     'municipality_type'] %}

-- column, unit
{% set measures = [
    ('persons_per_100',   'per_100_persons'),
    ('persons_thousands', 'thousands_persons'),
] %}

with fact as (

    select * from {{ ref('fact_social_economy') }}
    where indicator_code in ('assoc_volunteer_work', 'assoc_other_unpaid_work',
                             'assoc_cultural_meetings', 'assoc_civic_meetings',
                             'union_unpaid_work', 'assoc_donations')

),

labels as (

    select * from {{ ref('int_breakdown_labels') }}

),

-- One row per dataset with its overlapping codes, each written as
-- breakdown=code, so that the marts need one join instead of one per
-- breakdown.
nesting as (

    select
        dataset_code,
        array_agg(if(is_nested, concat(breakdown, '=', code), null)
                  ignore nulls)             as nested_codes,
        array_agg(if(has_nested, concat(breakdown, '=', code), null)
                  ignore nulls)             as parent_codes
    from {{ ref('int_nested_codes') }}
    where is_nested or has_nested
    group by dataset_code

),

-- One row per key, one column per measure. fact_social_economy has at most
-- one row per key, indicator and unit (its grain test), so each max() picks
-- a single value; assert_se_pivots_lose_nothing checks that none is lost.
pivoted as (

    select
        dataset_code,
        period_code,
        nuts_code,
        indicator_code,
        {% for b in breakdowns %}
        {{ b }},
        {% endfor %}
        {% for b in breakdowns %}
        any_value(is_total_{{ b }})         as is_total_{{ b }},
        {% endfor %}
        {% for column, unit in measures %}
        max(if(unit = '{{ unit }}', value, null))
                                            as {{ column }},
        max(if(unit = '{{ unit }}', status, null))
                                            as {{ column }}_status,
        {% endfor %}
        max(extracted_at)                   as extracted_at
    from fact
    group by
        dataset_code, period_code, nuts_code, indicator_code, {{ breakdowns | join(', ') }}

),

flagged as (

    select
        p.*,
        age_group in ('Y_GE14', 'Y_GE15')   as is_all_ages,
        -- the first dataset, by code, of those that publish the same cell
        row_number() over (
            partition by
                period_code, nuts_code, indicator_code, {{ breakdowns | join(', ') }}
            order by p.dataset_code
        ) = 1                               as is_main_row,
        {% for flag, codes in [('is_nested', 'nested_codes'),
                               ('has_nested', 'parent_codes')] %}
        (
            {% for b in breakdowns %}
            coalesce(concat('{{ b }}=', p.{{ b }}) in unnest(n.{{ codes }}), false)
            {% if not loop.last %}or{% endif %}
            {% endfor %}
        )                                   as {{ flag }}{{ ',' if not loop.last }}
        {% endfor %}
    from pivoted as p
    left join nesting as n
        on n.dataset_code = p.dataset_code

)

select
    -- time
    t.year,

    -- geography
    f.nuts_code,
    g.nuts_level,
    g.nuts_name_it,
    g.nuts_name_en,
    g.region_code,
    g.region_name,
    g.macro_area,
    g.is_aggregate,

    -- activity
    f.indicator_code,
    ind.label_it                    as indicator_label_it,
    ind.label_en                    as indicator_label_en,

    -- measures, each with its status (legend in status_legend)
    {% for m in measures %}
    f.{{ m[0] }},
    f.{{ m[0] }}_status,
    {% endfor %}

    -- which rows to use: see the header
    f.is_main_row,
    f.is_nested,
    f.has_nested,
    f.is_all_ages,

    -- breakdowns: harmonised code, its labels, whether it is the total
    {% for b in breakdowns %}
    f.{{ b }},
    {{ b }}_lbl.label_it            as {{ b }}_label_it,
    {{ b }}_lbl.label_en            as {{ b }}_label_en,
    {% if b != 'age_group' %}
    f.is_total_{{ b }},
    {% endif %}
    {% endfor %}

    -- source and provenance
    f.dataset_code,
    src.source_name,
    src.source_name_it,
    f.extracted_at

from flagged as f
left join {{ ref('dim_time') }} as t
    on t.period_code = f.period_code
left join {{ ref('dim_geography') }} as g
    on g.nuts_code = f.nuts_code
left join {{ ref('dim_indicator') }} as ind
    on ind.indicator_code = f.indicator_code
left join {{ ref('dim_source') }} as src
    on src.dataset_code = f.dataset_code
{% for b in breakdowns %}
left join labels as {{ b }}_lbl
    on  {{ b }}_lbl.breakdown = '{{ b }}'
    and {{ b }}_lbl.code      = f.{{ b }}
{% endfor %}
