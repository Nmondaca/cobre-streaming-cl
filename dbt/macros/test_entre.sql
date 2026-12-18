-- Test genérico: la columna está en [minimo, maximo] (los nulos no fallan)
{% test entre(model, column_name, minimo, maximo) %}
select *
from {{ model }}
where {{ column_name }} < {{ minimo }} or {{ column_name }} > {{ maximo }}
{% endtest %}
