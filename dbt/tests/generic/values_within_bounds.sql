{% test values_within_bounds(model, column_name, unit_column, bounds) %}

-- Fails with every row whose `column_name` lies outside the bounds set for
-- its unit. `bounds` maps each unit to [lower, upper], both inclusive; null
-- leaves that side open. A row whose unit is not in `bounds` (or is NULL)
-- also fails, so a new unit stops the build until someone gives it bounds.
-- NULL values are left to not_null tests.

select *
from {{ model }}
where {{ column_name }} is not null
  and case {{ unit_column }}
      {%- for unit, limits in bounds.items() %}
      {%- set lower = limits[0] %}
      {%- set upper = limits[1] %}
        when '{{ unit }}' then (
            {{ 'false' if lower is none else column_name ~ ' < ' ~ lower }}
            or {{ 'false' if upper is none else column_name ~ ' > ' ~ upper }}
        )
      {%- endfor %}
        else true
      end

{% endtest %}
