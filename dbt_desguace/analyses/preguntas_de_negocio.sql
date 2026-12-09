-- Las 4 preguntas que responde el proyecto. Correr con:
--   duckdb data/warehouse.duckdb < dbt_desguace/analyses/preguntas_de_negocio.sql

-- 1. Mercado (dato real DNRPA): ¿qué % de las bajas entra al circuito legal de recupero, por provincia?
select provincia, sum(bajas_total) as bajas, round(100.0 * sum(bajas_con_recuperacion) / sum(bajas_total), 1) as pct_recupero
from kpis.kpi_mercado_bajas group by provincia order by bajas desc;

-- 2. ¿Qué conviene desmontar?
select nombre, tasa_venta_pct, margen_medio_usd, margen_esperado_por_pieza_usd, recomendacion
from kpis.kpi_rotacion_autopartes;

-- 3. ¿Cuánto capital está parado en la estantería?
select a.categoria, count(*) as piezas_en_stock,
       count(*) filter (where f.dias_en_stock > 60) as mas_de_60_dias,
       round(sum(a.precio_referencia_usd)) as valor_referencia_usd
from marts.fct_piezas_recuperadas f join marts.dim_autoparte a using (autoparte_id)
where f.estado_stock = 'en_stock' group by a.categoria order by valor_referencia_usd desc;

-- 4. ¿Qué vehículos conviene comprar? Recupero según antigüedad
select rango_antiguedad, count(*) as vehiculos, round(avg(costo_compra_usd)) as compra_media_usd,
       round(avg(ingresos_venta_usd)) as vendido_medio_usd, round(avg(multiplo_recupero), 2) as multiplo_recupero
from kpis.kpi_recupero_por_vehiculo group by rango_antiguedad order by rango_antiguedad;
