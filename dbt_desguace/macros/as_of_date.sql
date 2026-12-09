{# Fecha de corte del análisis: var as_of_date o, si no se pasa, el último evento registrado #}
{% macro as_of_date() -%}
    {%- if var('as_of_date') -%}
        cast('{{ var("as_of_date") }}' as date)
    {%- else -%}
        (select greatest(
            (select max(fecha_desmontaje) from {{ ref('stg_desarmadero__desmontajes') }}),
            (select max(fecha_venta) from {{ ref('stg_desarmadero__ventas') }})
        ))
    {%- endif -%}
{%- endmacro %}
