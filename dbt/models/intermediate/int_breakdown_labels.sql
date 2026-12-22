-- One row per breakdown and harmonised code, with its labels, whether it is
-- the total, and the harmonised code it is nested in (parent_code: sector
-- 1_SPORT is part of 1, education ED2 part of ED0-2; NULL when not
-- nested).
--
-- breakdown_codes.csv is keyed on breakdown, provider and source code, and
-- several source codes share one harmonised code (ISTAT ITL and Eurostat
-- NAT both become NAT). A join from the facts to the seed on the harmonised
-- code alone would match one row per provider and duplicate the facts.
-- DISTINCT collapses the providers. If two providers give one harmonised
-- code different labels, is_total or parent_code, two rows survive and the
-- uniqueness test on (breakdown, code) fails before any mart is built.

select distinct
    breakdown,
    code,
    label_it,
    label_en,
    is_total,
    parent_code

from {{ ref('breakdown_codes') }}
