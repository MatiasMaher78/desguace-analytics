select
    tramite_tipo,
    case
        when tramite_tipo like '%RECUPERACION DE PIEZAS%' then 'recuperacion_piezas'
        when tramite_tipo like '%DEST/SIN/DESG/ENVEJ%'    then 'destruccion_siniestro_envejecimiento'
        when tramite_tipo like '%EXPORT%'                 then 'exportacion'
    end                                                   as tipo_baja,
    cast(tramite_fecha as date)                           as tramite_fecha,
    cast(fecha_inscripcion_inicial as date)               as fecha_inscripcion_inicial,
    cast(registro_seccional_codigo as integer)            as registro_seccional_codigo,
    registro_seccional_descripcion,
    registro_seccional_provincia                          as provincia,
    automotor_origen                                      as origen,
    cast(automotor_anio_modelo as integer)                as anio_modelo,
    upper(trim(automotor_tipo_descripcion))               as tipo,
    -- marca: primero limpieza por regla (códigos, puntos, diacríticos), después el seed corrige
    -- errores de tipeo puntuales (VOKSWAGEN, CHEVOLET)
    coalesce(n.marca, {{ limpiar_marca('b.automotor_marca_descripcion') }}) as marca,
    upper(trim(automotor_modelo_descripcion))             as modelo,
    titular_tipo_persona,
    periodo
from {{ source('raw', 'dnrpa_bajas') }} b
left join {{ ref('marcas_normalizacion') }} n
    on {{ limpiar_marca('b.automotor_marca_descripcion') }} = n.marca_original
