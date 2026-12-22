-- What each observation status flag means: the status_flags seed, copied
-- into the marts so that PowerBI, which reads this dataset only, can show
-- it beside a visual.
--
-- A legend to read, not a dimension to join. Eurostat combines letters
-- (bdu = b, d and u), so a status can match several rows or none; ISTAT
-- writes in lower case codes its codelist has in upper case; PowerBI
-- ignores case, so Eurostat p and ISTAT P would be one key; and the wide
-- marts have one status column per value column. Leave it unrelated in the
-- PowerBI model.

select
    provider,
    flag,
    label_it,
    label_en,
    notes

from {{ ref('status_flags') }}
