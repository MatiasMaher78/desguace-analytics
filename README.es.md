# desguace-analytics

[![ci](https://github.com/MatiasMaher78/desguace-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/MatiasMaher78/desguace-analytics/actions/workflows/ci.yml)

**En pocas palabras:** un desarmadero gana plata con pocas piezas y la pierde con muchas.
Este proyecto toma datos oficiales de bajas de autos en Argentina y le dice qué piezas conviene
desmontar, cuánto stock está parado y qué autos conviene comprar, controlando automáticamente
que se cumpla la ley de desarmaderos.

**Dato clave (real, corte del 9-dic-2026):** entre noviembre de 2025 y septiembre de 2026, el **53,6%** de las bajas de autos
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
| Orquestación (opcional) | Airflow 3.4 + Docker Compose | DAG mensual, un paso por tarea, reintentos de la descarga, reproceso por período y backfill |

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
python pipeline.py --periodo 2026-09  # reprocesar un solo mes (idempotente)
```

El resultado queda en `data/warehouse.duckdb`. Las cuatro preguntas de negocio están en `dbt_desguace/analyses/preguntas_de_negocio.sql`.

## Correr con Airflow (opcional)

`python pipeline.py` sigue siendo la forma principal de correr el proyecto. Airflow orquesta exactamente lo mismo: el DAG `desguace_mensual` tiene una tarea por paso (ingesta DNRPA → simulación → contratos y cuarentena → `dbt build` → KPIs → notificación). Cada tarea ejecuta `pipeline.py --step <paso>` en un entorno de Python propio del proyecto, separado del de Airflow, así que no hay lógica duplicada ni choque de versiones entre dbt, pandas y Airflow.

**Requisitos:** Docker Desktop (en Windows, con WSL2) con al menos 4 GB de memoria y Docker Compose v2.14 o superior.

**1. Configuración.** Copiá el ejemplo y completá las contraseñas y las dos claves. El archivo trae los comandos para generarlas:

```powershell
copy airflow\.env.example airflow\.env      # macOS/Linux: cp airflow/.env.example airflow/.env
```

`airflow/.env` no se versiona y no hay credenciales por defecto: si falta un valor, Compose no arranca y dice cuál.

**2. Levantar.** Desde la raíz del repo:

```bash
docker compose -f airflow/docker-compose.yaml up airflow-init
docker compose -f airflow/docker-compose.yaml up -d
```

La UI queda en http://localhost:8080, con `AIRFLOW_ADMIN_USER` y `AIRFLOW_ADMIN_PASSWORD` de tu `.env`. Corren api-server, scheduler, dag-processor y Postgres, con LocalExecutor. El repo se monta en solo lectura y los datos generados van al volumen `desguace-data`, separado de tu `data/` local.

**3. Carga inicial (una sola vez, con el volumen vacío).** Cada corrida del DAG procesa un mes y relee los 2 anteriores. Si arrancara con el volumen vacío, la primera corrida cargaría solo 3 meses en lugar de la ventana de 12. Por eso la ventana completa se carga una vez con `pipeline.py` sin `--periodo`:

```bash
docker compose -f airflow/docker-compose.yaml exec -w /opt/desguace airflow-scheduler /opt/desguace-venv/bin/python pipeline.py --source remote
```

Usá la misma fuente que pusiste en `DESGUACE_SOURCE`. En Git Bash, anteponé `MSYS_NO_PATHCONV=1` para que no convierta `/opt/desguace` en una ruta de Windows.

**4. Activar el DAG.** Se crea pausado. Activalo desde la UI o con:

```bash
docker compose -f airflow/docker-compose.yaml exec airflow-scheduler airflow dags unpause desguace_mensual
```

Corre el día 15 de cada mes a las 06:00 (hora de Buenos Aires). Procesa el mes anterior y relee los 2 previos (`ingesta.periodos_relectura`).

**Reprocesar un mes.** Desde la UI, *Trigger* con `{"periodo": "2026-10"}`, o:

```bash
docker compose -f airflow/docker-compose.yaml exec airflow-scheduler airflow dags trigger desguace_mensual --conf '{"periodo": "2026-10"}'
```

Las corridas manuales y los backfills reescriben **solo** la partición pedida. Para releer también meses anteriores, sumá `"periodos_relectura": 2`. Reprocesar el mismo mes con el mismo dato de origen da los mismos KPIs, sin duplicar filas.

**Backfill.** Desde la UI (*Trigger → Backfill*) o desde la consola, siempre con `--max-active-runs 1`:

```bash
docker compose -f airflow/docker-compose.yaml exec airflow-scheduler airflow backfill create --dag-id desguace_mensual --from-date 2026-09-01 --to-date 2026-10-31 --max-active-runs 1 --reprocess-behavior completed
```

Cada día 15 del rango es una corrida que procesa el mes anterior: el ejemplo reprocesa 2026-08 y 2026-09. **El backfill solo vale dentro de la ventana de `ingesta.meses_dnrpa`**: los 12 meses contados desde el período más nuevo en disco. Un período más viejo se rechaza con un error. Para cargar historia, primero subí `meses_dnrpa` en `config/supuestos.yml` (por ejemplo a 36) y después lanzá el backfill del rango. Con `remote`, cada período baja el ZIP anual de su año.

**Una sola fuente por volumen.** `sample` y `remote` no se mezclan. La ingesta registra la fuente en `raw/dnrpa_bajas/_fuente.txt`, y reprocesar un período con la otra fuente falla con `FuenteDistinta` en lugar de dejar meses reales junto a meses de la muestra. Para cambiar de fuente, repetí la carga inicial del paso 3 con la nueva: reconstruye la ventana completa. Para probar el DAG sin internet, poné `DESGUACE_SOURCE=sample`, hacé la carga inicial con `--source sample` y dispará `{"periodo": "2026-10"}`.

**Dónde quedan los resultados.** Cada corrida deja `/opt/desguace-data/runs/<run_id>/resumen.json` en el volumen. Para llevarte el warehouse:

```bash
docker compose -f airflow/docker-compose.yaml cp airflow-scheduler:/opt/desguace-data/warehouse.duckdb ./warehouse-airflow.duckdb
```

Para apagar: `docker compose -f airflow/docker-compose.yaml down`. Con `-v` se borran también los volúmenes: los datos y la base de Airflow.

## Por qué Airflow acá

No es por volumen: son unas 3.000 bajas por mes y `pipeline.py` las procesa en segundos. Es por cómo publica la fuente:

- **La DNRPA publica por mes y el último mes suele venir a medias.** Cada corrida programada vuelve a leer los 2 meses anteriores, y la ingesta deja en el resumen cuántas filas tenía cada mes antes y después.
- **La descarga falla.** La tarea `ingesta_dnrpa` tiene 4 reintentos con espera exponencial (de 10 minutos a 2 horas) sin tocar el resto del pipeline.
- **Hay que poder reprocesar un mes puntual.** El período es un parámetro, la partición se reemplaza (nunca se agrega) y los backfills quedan registrados con su historial.

**Límite conocido del flag `periodo_posiblemente_incompleto`.** `kpi_mercado_bajas` marca como posiblemente incompleto un período cuyas bajas con recupero caen más que `umbral_caida_volumen_mensual` (30%) contra el promedio de los anteriores, y el resumen de KPIs lo excluye. Pero el flag **solo evalúa el último período**. Ejemplo real: en diciembre de 2026 la DNRPA ya publicó noviembre con 1.623 bajas contra un promedio de 3.184 (−49%), y solo 174 con recupero contra 1.661 (−89,5%). Noviembre queda marcado y excluido. Cuando se publique diciembre, noviembre deja de ser el último período y el flag ya no lo marca, aunque siga incompleto. Lo compensa la relectura: la corrida del 15 de enero procesa diciembre y vuelve a leer noviembre y octubre, así que noviembre entra con lo que la DNRPA haya completado hasta entonces. Si después de tres corridas sigue incompleto, se reprocesa a mano con `{"periodo": "2026-11"}`.

**Un solo escritor: el pool `desguace_lake`.** DuckDB admite un solo proceso que escriba en `warehouse.duckdb`, y todas las tareas escriben en el lake. El DAG tiene `max_active_runs=1`, pero en Airflow 3 **los backfills no cuentan para ese límite**. Probándolo, un backfill corrió a la vez que la corrida programada y su `dbt build` falló con `Could not set lock on file`. Por eso todas las tareas usan el pool `desguace_lake` de 1 slot, que crea `airflow-init`, con prioridad creciente a lo largo de la cadena: nunca corren dos tareas a la vez, y una corrida empezada termina antes de que arranque otra.

| Situación | `python pipeline.py` | Airflow |
|---|---|---|
| Probar el proyecto, CI, cambiar un supuesto y ver el efecto | ✅ | |
| Corrida mensual programada, con reintentos de la descarga | | ✅ |
| Reprocesar un mes | ✅ `--periodo` (sin historial) | ✅ con historial y backfill de rangos |
| Sin Docker o con menos de 4 GB de memoria | ✅ | |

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
- Sumar al DAG de Airflow la fuente de precios como segunda ingesta, con su propia tarea y su control de frescura.
- Cambiar Parquet local por S3/GCS. El esquema de particiones ya es compatible.
- Serie histórica 2018–2026 (la DNRPA publica todos los años).

---

**Autor:** Matías Maher, Data Engineer con experiencia en homologación vehicular y en operaciones de reciclaje automotor · [Portfolio](https://matiasmaher78.github.io) · [GitHub](https://github.com/MatiasMaher78)
