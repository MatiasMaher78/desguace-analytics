-- ¿Qué conviene desmontar? Margen esperado por pieza desmontada = tasa de venta x margen medio.
with base as (
    select
        f.autoparte_id,
        count(*)                                                    as desmontadas,
        count(*) filter (where estado_stock = 'vendida')            as vendidas,
        count(*) filter (where estado_stock = 'en_stock')           as en_stock,
        count(*) filter (where dias_en_stock > 90)                  as en_stock_mas_90_dias,
        avg(margen_usd)                                             as margen_medio_usd,
        avg(dias_hasta_venta)                                       as dias_medios_hasta_venta,
        avg(costo_desmontaje_usd)                                   as costo_desmontaje_medio_usd
    from {{ ref('fct_piezas_recuperadas') }} f
    group by f.autoparte_id
)
select
    a.autoparte_id,
    a.nombre,
    a.categoria,
    a.criticidad,
    b.desmontadas,
    b.vendidas,
    b.en_stock,
    b.en_stock_mas_90_dias,
    round(100.0 * b.vendidas / b.desmontadas, 1)                    as tasa_venta_pct,
    round(b.margen_medio_usd, 2)                                    as margen_medio_usd,
    round(b.dias_medios_hasta_venta, 1)                             as dias_medios_hasta_venta,
    -- valor de lo que está en la estantería a precio de referencia
    round(b.en_stock * a.precio_referencia_usd, 0)                  as stock_valorizado_usd,
    round(b.vendidas * 1.0 / b.desmontadas * b.margen_medio_usd
          - (1 - b.vendidas * 1.0 / b.desmontadas) * b.costo_desmontaje_medio_usd, 2)
                                                                    as margen_esperado_por_pieza_usd,
    case
        when b.vendidas * 1.0 / b.desmontadas * b.margen_medio_usd
             - (1 - b.vendidas * 1.0 / b.desmontadas) * b.costo_desmontaje_medio_usd
             >= {{ var('umbral_desmontar_siempre_usd', 40) }} then 'desmontar siempre'
        when b.vendidas * 1.0 / b.desmontadas * b.margen_medio_usd
             - (1 - b.vendidas * 1.0 / b.desmontadas) * b.costo_desmontaje_medio_usd
             > 0 then 'desmontar si el estado es A/B'
        else 'no conviene: a compactación'
    end                                                             as recomendacion
from base b
join {{ ref('dim_autoparte') }} a using (autoparte_id)
order by margen_esperado_por_pieza_usd desc
