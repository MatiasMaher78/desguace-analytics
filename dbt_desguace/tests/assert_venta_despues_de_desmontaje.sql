-- Coherencia temporal del accumulating snapshot: no se vende lo que todavía no se desmontó.
select codigo_pieza, fecha_desmontaje, fecha_venta
from {{ ref('fct_piezas_recuperadas') }}
where fecha_venta < fecha_desmontaje
