-- Catálogo legal: "Listado básico de autopartes recuperables" (Anexo, Decreto 536/2025).
-- Es el tipo de pieza, no la unidad física: la unidad vive en la tabla de hechos.
select
    autoparte_id,
    nombre,
    restriccion_legal,
    restriccion_legal is not null                         as tiene_restriccion,
    categoria,
    criticidad,
    peso_kg,
    horas_desmontaje                                      as horas_desmontaje_estandar,
    precio_min_usd,
    precio_max_usd,
    (precio_min_usd + precio_max_usd) / 2                 as precio_referencia_usd,
    aplica_a
from {{ ref('autopartes_recuperables') }}
