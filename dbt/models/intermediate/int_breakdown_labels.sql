-- One row per breakdown and harmonised code, with its labels.
--
-- breakdown_codes.csv is keyed on breakdown, provider and source code, and
-- several source codes share one harmonised code (ISTAT ITL and Eurostat
-- NAT both become NAT). A join from the facts to the seed on the harmonised
-- code alone would match one row per provider and duplicate the facts.
-- DISTINCT collapses the providers. If two providers give one harmonised
-- code different labels or a different is_total, two rows survive and the
-- uniqueness test on (breakdown, code) fails before any mart is built.

select distinct
    breakdown,
    code,
    label_it,
    label_en,
    is_total

from {{ ref('breakdown_codes') }}
