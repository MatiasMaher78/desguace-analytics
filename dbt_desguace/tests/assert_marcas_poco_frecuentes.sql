{{ config(severity = 'warn') }}
-- Vigilancia de calidad: una marca con menos de 5 bajas en la ventana que se parece mucho
-- (Jaro-Winkler >= 0.90) a una marca grande (>= 100 bajas) suele ser una variante nueva
-- (tipeo, guion, modelo pegado). No falla: se revisa y, si corresponde, se suma al seed
-- marcas_normalizacion. Las marcas raras que no se parecen a ninguna grande son reales
-- (acoplados, autos de nicho, históricas) y no se listan.
-- Excepción: carroceros de ómnibus (chasis + carrocería, p. ej. VOLKSWAGEN/MARCOPOLO)
-- son legítimos y se parecen a la marca del chasis. Ídem las marcas históricas de IKA
-- (Industrias Kaiser Argentina: JEEP IKA, IKA RENAULT).
with conteo as (
    select marca, count(*) as bajas
    from {{ ref('stg_dnrpa__bajas') }}
    group by marca
),
raras as (
    select * from conteo
    where bajas < 5
      and not regexp_matches(marca, 'MARCOPOLO|BUSSCAR|COMIL|\bIKA\b')
),
grandes as (
    select * from conteo where bajas >= 100
)
select
    r.marca,
    r.bajas,
    g.marca                                          as parecida_a,
    round(jaro_winkler_similarity(r.marca, g.marca), 3) as similitud
from raras r
join grandes g on jaro_winkler_similarity(r.marca, g.marca) >= 0.90
qualify row_number() over (partition by r.marca order by similitud desc) = 1
