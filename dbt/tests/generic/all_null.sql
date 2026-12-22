{% test all_null(model, column_name) %}

-- Fails with every row where `column_name` has a value. The reverse of
-- not_null: for an attribute that is empty everywhere today and whose
-- meaning would have to be decided before it is carried further (Eurostat
-- and ISTAT obs_conf and obs_pre_break, December 2026). Usually blocking.

select *
from {{ model }}
where {{ column_name }} is not null

{% endtest %}
