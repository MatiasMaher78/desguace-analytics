{#
  VIN ISO 3779: 17 caracteres alfanuméricos sin I, O ni Q.
  Aplica a los VIN de 17 caracteres (formato 'iso' o 'sin_wmi'): los autos argentinos anteriores a la
  adopción del VIN tienen números de chasis de otro formato y no deben fallar.
#}
{% test vin_iso_3779(model, column_name, formato_column) %}
select *
from {{ model }}
where {{ formato_column }} in ('iso', 'sin_wmi')
  and ({{ column_name }} is null
       or not regexp_full_match({{ column_name }}, '^[A-HJ-NPR-Z0-9]{17}$'))
{% endtest %}
