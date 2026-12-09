-- ¿Cuánto se recupera de cada vehículo comprado?
-- realizado = solo lo ya vendido; potencial = realizado + stock a precio de referencia
with piezas as (
    select
        vehiculo_id,
        count(*)                                                    as piezas_desmontadas,
        count(*) filter (where estado_stock = 'vendida')            as piezas_vendidas,
        sum(f.peso_kg)                                              as kg_recuperados,
        coalesce(sum(precio_venta_usd), 0)                          as ingresos_venta_usd,
        coalesce(sum(a.precio_referencia_usd) filter (where estado_stock = 'en_stock'), 0)
                                                                    as stock_valorizado_usd,
        sum(costo_desmontaje_usd)                                   as costo_desmontaje_usd
    from {{ ref('fct_piezas_recuperadas') }} f
    join {{ ref('dim_autoparte') }} a using (autoparte_id)
    group by vehiculo_id
)
select
    v.vehiculo_id,
    v.marca,
    v.modelo,
    v.anio_modelo,
    v.rango_antiguedad,
    v.fecha_ingreso,
    v.costo_compra_usd,
    coalesce(p.piezas_desmontadas, 0)                               as piezas_desmontadas,
    coalesce(p.piezas_vendidas, 0)                                  as piezas_vendidas,
    coalesce(p.kg_recuperados, 0)                                   as kg_recuperados,
    coalesce(p.ingresos_venta_usd, 0)                               as ingresos_venta_usd,
    coalesce(p.costo_desmontaje_usd, 0)                             as costo_desmontaje_usd,
    coalesce(p.ingresos_venta_usd, 0) - coalesce(p.costo_desmontaje_usd, 0) - v.costo_compra_usd
                                                                    as resultado_realizado_usd,
    coalesce(p.stock_valorizado_usd, 0)                             as stock_valorizado_usd,
    -- potencial: si se vendiera el stock a precio de referencia (cota optimista)
    coalesce(p.ingresos_venta_usd, 0) + coalesce(p.stock_valorizado_usd, 0)
        - coalesce(p.costo_desmontaje_usd, 0) - v.costo_compra_usd as resultado_potencial_usd,
    round(coalesce(p.ingresos_venta_usd, 0) / nullif(v.costo_compra_usd, 0), 2)
                                                                    as multiplo_recupero
from {{ ref('dim_vehiculo') }} v
left join piezas p using (vehiculo_id)
