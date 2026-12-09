-- Un vehículo entra una sola vez al desarmadero: sus atributos quedan congelados al ingreso
-- (kilometraje incluido), así que no hace falta historizar (SCD tipo 1 alcanza).
with ingresos as (
    select * from {{ ref('stg_desarmadero__ingresos') }}
)
select
    i.certificado_baja                                    as vehiculo_id,
    i.vin,
    i.vin_formato,
    case when i.vin_formato = 'iso' then left(i.vin, 3) end as wmi,
    w.pais_fabricacion,
    case when i.vin_formato = 'iso'
         then substr(i.vin, 9, 1) = {{ vin_check_digit('i.vin') }} end as vin_digito_control_ok,
    i.marca,
    i.modelo,
    i.tipo,
    i.anio_modelo,
    year(i.fecha_ingreso) - i.anio_modelo                 as antiguedad_anios,
    case
        when year(i.fecha_ingreso) - i.anio_modelo <= 10 then '0-10'
        when year(i.fecha_ingreso) - i.anio_modelo <= 20 then '11-20'
        else '20+'
    end                                                   as rango_antiguedad,
    i.km_odometro,
    i.origen,
    i.provincia_registro,
    i.tramite_fecha,
    i.fecha_ingreso,
    i.costo_compra_usd
from ingresos i
left join {{ ref('wmi_marcas') }} w
    on i.vin_formato = 'iso' and left(i.vin, 3) = w.wmi
