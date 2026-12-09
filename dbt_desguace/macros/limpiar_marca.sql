{#
  Limpieza por regla de la marca DNRPA, ANTES del join al seed marcas_normalizacion:
  diacríticos a ASCII (CITROËN -> CITROEN), sin sufijo "(NNN)" (PEUGEOT (104)), sin prefijo
  "-NNN-" (-044-FIAT), sin puntos al inicio/fin (.RENAULT, VOLKSWAGEN.) y sin espacios dobles.
  Espejo en Python: ingest/common.py::limpiar_marca (el simulador la usa). Si cambia una, cambiar la otra.
#}
{% macro limpiar_marca(col) -%}
trim(regexp_replace(
    regexp_replace(
        regexp_replace(
            regexp_replace(upper(strip_accents(trim({{ col }}))), '\s*\(\d+\)$', ''),
            '^-\d+-\s*', ''),
        '^[.\s]+|[.\s]+$', '', 'g'),
    '\s{2,}', ' ', 'g'))
{%- endmacro %}
