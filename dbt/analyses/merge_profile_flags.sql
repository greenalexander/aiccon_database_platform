-- Merge fix (dbt refactor, step 6), profiling checkpoint. Observation flags
-- (decision D6) by dataset: each obs_status code (NULL = no flag) with its
-- row count and years. Eurostat: e estimated, p provisional, b break in
-- series, among others; ISTAT codes from its OBS_STATUS codelist.
--
-- From dbt/:
--   uv run dbt show -s merge_profile_flags --limit 200 --output json

{% set domains = ['labour', 'social_economy'] %}

with rows_ as (

    {% for d in domains %}
    select '{{ d }}' as domain, source_id, dataset_code, obs_status, obs_conf,
           obs_pre_break, time
    from {{ source('raw', 'raw_' ~ d) }}
    {% if not loop.last %}union all{% endif %}
    {% endfor %}

)

select
    domain,
    source_id                                                       as provider,
    dataset_code,
    obs_status,
    count(*)                                                        as n_rows,
    countif(obs_conf is not null)                                   as n_obs_conf,
    countif(obs_pre_break is not null)                              as n_obs_pre_break,
    string_agg(distinct cast(time as string) order by cast(time as string)) as years

from rows_
group by domain, provider, dataset_code, obs_status
order by domain, provider, dataset_code, obs_status
