-- Dato 100% real (DNRPA): ¿qué parte de las bajas pasa por el circuito legal de recupero de piezas?
-- Cada baja "destrucción/siniestro/envejecimiento" es un vehículo cuyas piezas no entraron al mercado formal.
with bajas as (
    select * from {{ ref('stg_dnrpa__bajas') }}
),
por_provincia as (
    select
        periodo,
        provincia,
        count(*)                                                        as bajas_total,
        count(*) filter (where tipo_baja = 'recuperacion_piezas')        as bajas_con_recuperacion,
        count(*) filter (where tipo_baja = 'destruccion_siniestro_envejecimiento') as bajas_destruccion,
        count(*) filter (where tipo_baja = 'exportacion')                as bajas_exportacion,
        round(100.0 * count(*) filter (where tipo_baja = 'recuperacion_piezas') / count(*), 1)
                                                                        as pct_con_recuperacion,
        round(avg(year(tramite_fecha) - anio_modelo), 1)                as antiguedad_media_anios
    from bajas
    group by all
),
-- Un mes recién publicado puede venir incompleto: si las bajas con recupero del último
-- período caen más del umbral contra el promedio de los anteriores, se marca.
control_periodo as (
    select
        periodo,
        periodo = max(periodo) over ()
        and sum(bajas_con_recuperacion) < (1 - {{ var('umbral_periodo_incompleto', 0.30) }})
            * avg(sum(bajas_con_recuperacion)) over (order by periodo
                  rows between unbounded preceding and 1 preceding) as periodo_posiblemente_incompleto
    from por_provincia
    group by periodo
)
select
    p.*,
    coalesce(c.periodo_posiblemente_incompleto, false) as periodo_posiblemente_incompleto
from por_provincia p
join control_periodo c using (periodo)
