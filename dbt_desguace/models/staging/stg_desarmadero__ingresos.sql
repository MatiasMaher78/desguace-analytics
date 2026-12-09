select
    certificado_baja,
    upper(trim(vin))                                      as vin,
    -- sin_wmi: VIN de 17 caracteres de una marca que no está en wmi_marcas; no se puede
    -- verificar la coherencia WMI-marca, pero la sintaxis ISO sí se valida.
    case when cast(anio_modelo as integer) < {{ var('anio_vin_iso', 1990) }} then 'legacy'
         when upper(trim(marca)) not in (select marca from {{ ref('wmi_marcas') }}) then 'sin_wmi'
         else 'iso' end                                   as vin_formato,
    upper(trim(marca))                                    as marca,
    upper(trim(modelo))                                   as modelo,
    upper(trim(tipo))                                     as tipo,
    cast(anio_modelo as integer)                          as anio_modelo,
    origen,
    provincia_registro,
    cast(tramite_fecha as date)                           as tramite_fecha,
    cast(fecha_ingreso as date)                           as fecha_ingreso,
    cast(km_odometro as integer)                          as km_odometro,
    cast(costo_compra_usd as decimal(12, 2))              as costo_compra_usd
from {{ source('raw', 'desarmadero_ingresos') }}
