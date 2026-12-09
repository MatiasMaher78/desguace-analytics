-- Decreto 536/2025: el desarme solo puede empezar una vez entregado el Certificado de Baja y Desarme.
-- Una pieza desmontada antes de la baja registral es una pieza de origen dudoso.
select codigo_pieza, vehiculo_id, fecha_baja_registral, fecha_desmontaje
from {{ ref('fct_piezas_recuperadas') }}
where fecha_desmontaje < fecha_baja_registral
