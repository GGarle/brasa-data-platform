{# celda de 1° × 1°: un número único por cada par (fila de latitud, columna de longitud) #}
{% macro grid_cell_id(latitude, longitude) %}
    cast((floor({{ latitude }}) + 90) * 360 + (floor({{ longitude }}) + 180) as integer)
{% endmacro %}
