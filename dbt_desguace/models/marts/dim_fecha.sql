with limites as (
    select min(fecha_ingreso) as desde, {{ as_of_date() }} as hasta
    from {{ ref('stg_desarmadero__ingresos') }}
)
select
    cast(d as date)                                       as fecha,
    year(d)                                               as anio,
    month(d)                                              as mes,
    strftime(d, '%Y-%m')                                  as periodo,
    isodow(d)                                             as dia_semana,
    isodow(d) between 1 and 5                             as es_dia_habil
from limites, range(desde, hasta + interval 1 day, interval 1 day) t(d)
