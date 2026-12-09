{#
  Accumulating snapshot (Kimball): una fila por pieza física recuperada.
  La fila nace al desmontar y se completa cuando la pieza se vende.
  Grano: codigo_pieza (dimensión degenerada: identifica la unidad, no el tipo).
#}
with desmontajes as (
    select * from {{ ref('stg_desarmadero__desmontajes') }}
),
ventas as (
    select * from {{ ref('stg_desarmadero__ventas') }}
),
vehiculos as (
    select vehiculo_id, fecha_ingreso, tramite_fecha from {{ ref('dim_vehiculo') }}
),
autopartes as (
    select autoparte_id, peso_kg from {{ ref('dim_autoparte') }}
)
select
    d.codigo_pieza,
    d.certificado_baja                                    as vehiculo_id,
    d.autoparte_id,
    d.estado,
    -- hitos del proceso
    v.tramite_fecha                                       as fecha_baja_registral,
    v.fecha_ingreso,
    d.fecha_desmontaje,
    s.fecha_venta,
    s.factura,
    -- métricas
    a.peso_kg,
    d.horas_desmontaje,
    round(d.horas_desmontaje * {{ var('costo_hora_taller_usd', 9.0) }}, 2) as costo_desmontaje_usd,
    s.precio_venta_usd,
    case when s.fecha_venta is not null
         then s.precio_venta_usd - round(d.horas_desmontaje * {{ var('costo_hora_taller_usd', 9.0) }}, 2)
    end                                                   as margen_usd,
    case when s.fecha_venta is not null then 'vendida' else 'en_stock' end as estado_stock,
    datediff('day', d.fecha_desmontaje, s.fecha_venta)   as dias_hasta_venta,
    case when s.fecha_venta is null
         then datediff('day', d.fecha_desmontaje, {{ as_of_date() }}) end as dias_en_stock
from desmontajes d
left join ventas s     using (codigo_pieza)
left join vehiculos v  on d.certificado_baja = v.vehiculo_id
left join autopartes a using (autoparte_id)
