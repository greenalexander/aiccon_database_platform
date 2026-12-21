{% macro out_of_scope_reason(nuts_code) %}

{#-
    Why a row falls outside the platform's geographic scope, or NULL when
    it is in scope. Reproduces database/build_db.py's _filter_geography:
    keep Italian codes at every level and two-letter (national) codes for
    other countries; drop rows the merge could not map to a territory,
    Extra-Regio codes, and sub-national codes of other countries.

    Used by every staging model, so that both domains apply the same rule
    (and the parity tests against aiccon_data keep holding).
-#}

    case
        when {{ nuts_code }} is null
            then 'no_territory'
        when regexp_contains({{ nuts_code }}, r'^[A-Z]{2}Z+$')
            then 'extra_regio'
        when not (starts_with({{ nuts_code }}, 'IT') or length({{ nuts_code }}) = 2)
            then 'foreign_subnational'
    end

{% endmacro %}
