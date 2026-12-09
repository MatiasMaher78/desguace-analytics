select
    codigo_pieza,
    certificado_baja,
    cast(autoparte_id as integer)                         as autoparte_id,
    estado,
    cast(horas_desmontaje as decimal(6, 2))               as horas_desmontaje,
    cast(fecha_desmontaje as date)                        as fecha_desmontaje
from {{ source('raw', 'desarmadero_desmontajes') }}
