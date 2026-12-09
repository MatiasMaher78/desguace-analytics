# desguace-analytics

[![ci](https://github.com/MatiasMaher78/desguace-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/MatiasMaher78/desguace-analytics/actions/workflows/ci.yml)

**En pocas palabras:** un desarmadero gana plata con pocas piezas y la pierde con muchas.
Este proyecto toma datos oficiales de bajas de autos en Argentina y le dice qué piezas conviene
desmontar, cuánto stock está parado y qué autos conviene comprar, controlando automáticamente
que se cumpla la ley de desarmaderos.

**Dato clave (real):** entre noviembre de 2025 y septiembre de 2026, el **53,6%** de las bajas de autos
del país se hicieron con recuperación de piezas. En Entre Ríos fue el **36,9%** (sobre 971 bajas en total).
Fuente: DNRPA, [datos.jus.gob.ar](https://datos.jus.gob.ar/dataset/bajas-de-autos). Octubre de 2026 se excluye porque la publicación parece incompleta.

![% de bajas con recuperación de piezas por provincia](docs/img/recupero_por_provincia_es.png)

![Margen esperado por pieza desmontada](docs/img/margen_por_autoparte_es.png)

**Analítica de recupero de autopartes para un desarmadero habilitado en Argentina: un pipeline ELT local y gratuito con Python, Parquet, DuckDB y dbt.**

🇬🇧 [Read in English](README.md)

> Responde cuatro preguntas de negocio que se hace el dueño de un desarmadero y convierte las reglas de la Ley 25.761 y del Decreto 536/2025 en tests automáticos de datos.

---

## El problema

En Argentina, un vehículo dado de baja *con recuperación de piezas* solo puede desarmarlo un desarmadero inscripto en el RUDAC. Cada pieza recuperada necesita un código identificatorio oficial, ese código tiene que figurar en la factura de venta y solo se pueden revender las piezas de un listado legal de 30 ítems.

El desarmadero gana plata con pocas piezas y la pierde con muchas: horas de desmontaje, espacio en la estantería y piezas que nunca se venden. Este proyecto convierte la operación diaria en cuatro respuestas:

| # | Pregunta | Modelo |
|---|---|---|
| 1 | ¿Qué parte del mercado pasa por el circuito legal de recupero, por provincia? | `kpi_mercado_bajas` (**dato real DNRPA**) |
| 2 | ¿Qué piezas conviene desmontar y cuáles mandar directo a compactación? | `kpi_rotacion_autopartes` |
| 3 | ¿Cuánto capital está parado en la estantería? | `fct_piezas_recuperadas` |
| 4 | ¿Qué vehículos conviene comprar? ¿Cuánto se recupera por vehículo según su antigüedad? | `kpi_recupero_por_vehiculo` |

## Arquitectura

```mermaid
flowchart LR
    A[Datos abiertos DNRPA<br/>CSV mensual de bajas] -->|ingest/dnrpa.py| B[(raw/dnrpa_bajas<br/>periodo=AAAA-MM)]
    B -->|vehículos reales con<br/>baja con recupero| C[Simulador del desarmadero<br/>eventos JSON diarios]
    C -->|ingest/desarmadero.py<br/>contratos + cuarentena<br/>+ alerta de volumen| D[(raw/desarmadero_*<br/>dt=AAAA-MM-DD)]
    C -.->|registros rechazados| Q[(quarantine/)]
    B --> E[dbt + DuckDB]
    D --> E
    E --> F[staging → estrella → KPIs<br/>38 tests]
    F --> G[resumen JSON de la corrida<br/>+ webhook opcional]
```

| Capa | Herramienta | Detalle |
|---|---|---|
| Ingesta | Python, pandas | Particiones estilo Hive idempotentes: re-procesar un día lo reemplaza, no lo duplica |
| Almacenamiento | Parquet en disco local | Organizado como un data lake sobre object storage |
| Cómputo | DuckDB | Consulta los Parquet en el lugar, sin servidor de base de datos |
| Transformación | dbt-duckdb | staging → marts (modelo estrella) → kpis |
| Calidad | Contratos en Python + tests de dbt | Cuarentena, rechazo en cascada, monitoreo de volumen, reglas legales |
| Orquestación | `pipeline.py` | Un comando, logs JSON estructurados, código de salida distinto de cero si falla |

## Datos: qué es real y qué es simulado

| Fuente | Estado | Por qué |
|---|---|---|
| **DNRPA – Bajas de autos** (datos.jus.gob.ar) | ✅ Real, pública, mensual | Todas las bajas definitivas del país: tipo, fecha, marca, modelo, año, provincia |
| **Listado legal de autopartes** (Anexo, Decreto 536/2025) | ✅ Real | Las 30 piezas recuperables, con sus restricciones (puertas sin bisagras, motor sin despiezar sus componentes internos, etc.) |
| **Operación del desarmadero** | 🧪 Simulada | Ningún desarmadero publica su inventario. El simulador usa como insumo **vehículos reales tomados de los datos de la DNRPA** |
| **Precios, pesos, horas de taller** | 🧪 Estimaciones | Documentadas y editables en `config/supuestos.yml` y en el CSV de seeds; se contrastaron las 6 piezas de mayor margen con publicaciones de MercadoLibre Argentina (dic-2026) y se ajustaron 4 precios |

El repo incluye una **muestra sintética con el esquema exacto de la DNRPA**, así corre sin internet. Con `--source remote` se descargan los archivos reales.

## Cómo correrlo (Windows, macOS, Linux)

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows  |  source .venv/bin/activate (macOS/Linux)
pip install -r requirements.txt

python pipeline.py                    # muestra local
python pipeline.py --source remote    # datos reales de la DNRPA
python pipeline.py --simulate-outage  # ver cómo se dispara la alerta de volumen
```

El resultado queda en `data/warehouse.duckdb`. Las cuatro preguntas de negocio están en `dbt_desguace/analyses/preguntas_de_negocio.sql`.

## Decisiones de diseño (la parte que vale la pena leer)

1. **Grano: tipo de pieza vs. pieza física.** `dim_autoparte` guarda el *tipo* de pieza (el listado legal). Cada unidad física se identifica por su código oficial, que vive en la tabla de hechos como dimensión degenerada. Poner el ID de la unidad en la dimensión es un error común: infla la dimensión y rompe el grano.

2. **Accumulating snapshot.** Una pieza pasa por varios hitos: baja registral, ingreso, desmontaje y venta. Con una fila por pieza que se actualiza al venderse, los días hasta la venta y la antigüedad del stock quedan como una columna simple en lugar de un self-join.

3. **La regla del VIN tiene que respetar la realidad.** "VIN = 17 caracteres" falla con los autos argentinos viejos, que tienen números de chasis anteriores al estándar ISO. El contrato es condicional:
   - ISO 3779 (17 caracteres, sin I/O/Q) solo aplica desde un año-modelo configurable.
   - El dígito de control (posición 9) es `warn` y no `error`, porque solo es obligatorio en Norteamérica.
   - El código del fabricante (WMI) se cruza con la marca declarada. Las marcas que no están en la tabla de WMI quedan como `sin_wmi`: se valida la sintaxis del VIN, pero el cruce de WMI se omite en lugar de fallar con un código inventado.

4. **Cuarentena en cascada.** Un registro malo no frena el lote: se aparta con su motivo. Si se rechaza un vehículo, se rechazan también sus piezas y las ventas de esas piezas. Sin la cascada, en el warehouse aparecían ventas de piezas que "no existían", y los tests `relationships` lo detectaron. Así se incorporó la regla.

5. **Alerta de volumen contra el mismo día de la semana.** Un sábado siempre parece una caída al lado de un martes. Cada día hábil se compara con el promedio del mismo día de la semana en las cuatro semanas anteriores, para no confundir el ritmo semanal del taller con una falla de la fuente. `--simulate-outage` muestra la alerta en acción.

6. **La ley como tests.**
   - Desarme solo después del certificado de baja (`assert_desmontaje_despues_de_baja_registral`).
   - Toda venta lleva el código de la pieza (`not_null` + `relationships`).
   - Solo piezas del listado legal (se aparta en la ingesta).
   - Cada pieza recuperable lleva su propio código, aunque se venda junto con otra (por ejemplo, motor + volante): `unique` + `not_null` sobre codigo_pieza.

7. **Minimización de datos.** El archivo de la DNRPA trae género, año y país de nacimiento del primer titular. Nada de eso responde una pregunta de negocio, así que se descarta en la ingesta y nunca llega al lake.

8. **USD, no ARS.** Con inflación alta, comparar en pesos mes contra mes engaña, así que todos los montos se modelan en dólares.

## Resultados de ejemplo (corrida remota, DNRPA nov 2025–oct 2026 · operación simulada: ilustrativos, no son datos reales)

| Hallazgo | Valor |
|---|---|
| Piezas más rentables por unidad desmontada | Motor semiarmado, caja de transferencia 4x4, turbocompresor |
| Piezas que en promedio pierden plata | 3 de 30 (baratas y de baja rotación: tapizado de techo, tablero, bomba de agua) |
| Múltiplo de recupero, vehículos de más de 20 años | **2,3×** el precio de compra, contra **0,8×** en los de menos de 10 años (hasta ahora) |
| Piezas con más de 60 días en estantería | ~79% del stock actual |

El punto de ingeniería no son estos números, que salen de mis supuestos. Es que si cambiás un supuesto en `config/supuestos.yml` y volvés a correr, obtenés una respuesta nueva y testeada en unos 10 segundos.

## Próximos pasos

- Reemplazar los precios estimados por una fuente real de precios de autopartes usadas, con control de frescura: un precio de 7 días o más no se usa.
- Pasar `pipeline.py` a Prefect o Dagster cuando haya más de una fuente y una agenda de ejecución.
- Cambiar Parquet local por S3/GCS. El esquema de particiones ya es compatible.
- Serie histórica 2018–2026 (la DNRPA publica todos los años).

---

**Autor:** Matías Maher, Data Engineer con experiencia en homologación vehicular y en operaciones de reciclaje automotor · [Portfolio](https://matiasmaher78.github.io) · [GitHub](https://github.com/MatiasMaher78)
