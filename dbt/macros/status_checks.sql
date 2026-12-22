{% macro status_checks(relation) %}

{#-
    One row per provider and observation status found in `relation` (a CTE
    or model with provider and status columns), with status_in_seed: true
    when the status_flags seed explains the code (decision P8).

    Eurostat combines one-letter flags (bdu = break in series, definition
    differs, low reliability), so every letter must be in the seed. ISTAT's
    codes are whole codes, and its CSV writes them in lower case where the
    codelist has upper case (p for P), so they are compared in upper case.

    Rows without a status are not listed: the caller joins on provider and
    status and counts a NULL status as found. Used by int_labour and
    int_social_economy, so that both domains read status the same way.
-#}

    select
        st.provider,
        st.status,
        logical_and(f.flag is not null) as status_in_seed
    from (
        select distinct provider, status
        from {{ relation }}
        where status is not null
    ) as st
    cross join unnest(
        if(st.provider = 'eurostat', split(st.status, ''), [upper(st.status)])
    ) as part
    left join {{ ref('status_flags') }} as f
        on  f.provider = st.provider
        and f.flag     = part
    group by st.provider, st.status

{% endmacro %}
