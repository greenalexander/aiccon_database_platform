-- Volunteering in Italy, 2013 and 2023 (ISTAT, Indagine sul volontariato),
-- with every measure side by side (decisions P11, D2). One row per dataset,
-- year, territory and combination of breakdowns; each value column has its
-- own _status column (P7), empty in every row in December 2026.
--
-- VOLON1_1 to 1_6, persons aged 15 and over:
--   volunteers_thousands       volunteers, thousands
--   volunteers_rate_pct        per 100 people with the same characteristics
--   volunteers_share_pct       share of all volunteers: the categories of
--                              activity_type (VOLON1_2) and years_active
--                              (VOLON1_3), where ISTAT changes the base
--   hours_total_thousands_4w   hours in the past four weeks, thousands
--   hours_average_4w           hours per volunteer in the past four weeks
-- VOLON_ORG1_1 to 1_4, volunteers through a group or organisation:
--   org_volunteers_thousands   thousands
--   org_volunteers_share_pct   share of organised volunteers
--
-- What ISTAT does not publish is NULL:
--   * volunteers_thousands for volunteering_form TOTAL. The thousands exist
--     for direct (DIRVOL) and organised (ORGVOL) volunteering only. The two
--     must not be added: one person can do both (in 2023 the rates are 4.9
--     and 6.2, the total 9.1). Hours do add up across the two forms.
--   * hours by activity_type and years_active for men and women separately.
--   * a total row in VOLON_ORG1_1 (sector) and VOLON_ORG1_3 (motivation),
--     and in VOLON_ORG1_2 and 1_4 for 2013.
--
-- Which rows to use:
--   is_main_row   The same totals are published in several datasets (Italy,
--                 all ages, in all six VOLON1 ones). True on one row per
--                 distinct cell. Keep it true unless a visual is filtered
--                 to a single dataset.
--   is_nested, has_nested   Overlapping codes (sector 1 = 1_CULREC +
--                 1_SPORT; labour status 11 = 12 + 4 to 7). Leave out
--                 is_nested for the coarse categories, has_nested for the
--                 detailed ones (int_nested_codes).
--   is_all_ages   Age 15 and over. No age band counts as a total in
--                 breakdown_codes, so there is no is_total_age_group here.
-- Rates and averages are never summed. Shares by motivation and impact add
-- to more than 100, as several answers are allowed.
--
-- Municipality types (VOLON1_6) have Italy as their territory (D5): for
-- Italy itself keep is_total_municipality_type. labour_status_b is left
-- out: it belongs to the associationism survey.

{% set breakdowns = ['gender', 'age_group', 'education',
                     'volunteering_form', 'activity_type', 'years_active',
                     'labour_status', 'household_size', 'econ_resources',
                     'municipality_type', 'multi_membership', 'org_sector',
                     'org_type', 'motivation', 'personal_impact'] %}

-- column, indicator, unit
{% set measures = [
    ('volunteers_thousands',     'volunteers',      'thousands_persons'),
    ('volunteers_rate_pct',      'volunteers',      'percentage'),
    ('volunteers_share_pct',     'volunteers',      'percentage_of_volunteers'),
    ('hours_total_thousands_4w', 'volunteer_hours', 'thousands_hours_4w'),
    ('hours_average_4w',         'volunteer_hours', 'hours_per_volunteer_4w'),
    ('org_volunteers_thousands', 'org_volunteers',  'thousands_persons'),
    ('org_volunteers_share_pct', 'org_volunteers',  'percentage_of_org_volunteers'),
] %}

with fact as (

    select * from {{ ref('fact_social_economy') }}
    where indicator_code in ('volunteers', 'volunteer_hours', 'org_volunteers')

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
        {% for b in breakdowns %}
        {{ b }},
        {% endfor %}
        {% for b in breakdowns %}
        any_value(is_total_{{ b }})         as is_total_{{ b }},
        {% endfor %}
        {% for column, indicator, unit in measures %}
        max(if(indicator_code = '{{ indicator }}' and unit = '{{ unit }}', value, null))
                                            as {{ column }},
        max(if(indicator_code = '{{ indicator }}' and unit = '{{ unit }}', status, null))
                                            as {{ column }}_status,
        {% endfor %}
        max(extracted_at)                   as extracted_at
    from fact
    group by
        dataset_code, period_code, nuts_code, {{ breakdowns | join(', ') }}

),

flagged as (

    select
        p.*,
        -- organised-volunteering rows have no age
        coalesce(age_group = 'Y_GE15', true) as is_all_ages,
        -- the first dataset, by code, of those that publish the same cell
        row_number() over (
            partition by
                period_code, nuts_code, {{ breakdowns | join(', ') }}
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
left join {{ ref('dim_source') }} as src
    on src.dataset_code = f.dataset_code
{% for b in breakdowns %}
left join labels as {{ b }}_lbl
    on  {{ b }}_lbl.breakdown = '{{ b }}'
    and {{ b }}_lbl.code      = f.{{ b }}
{% endfor %}
