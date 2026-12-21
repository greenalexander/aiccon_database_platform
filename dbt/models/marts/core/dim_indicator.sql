-- One row per indicator, from indicators.csv.
select
    indicator_code,
    label_it,
    label_en,
    unit_default,
    headline_age_group,
    notes
from {{ ref('indicators') }}