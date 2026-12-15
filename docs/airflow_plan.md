# Plan: Airflow como orquestador opcional

Estado: **aprobado el 15-dic-2026, con cambios** (incorporados abajo). Fase 1 cerrada.

Objetivo: sumar un DAG de Airflow que orqueste el pipeline mes a mes, permita reprocesar un
período puntual y reintente la descarga de la DNRPA, sin perder `python pipeline.py` como forma
principal de correr el proyecto y sin duplicar lógica.

Fuera de alcance: deploy en la nube, Kubernetes y cambios en la lógica de negocio de los modelos dbt.

---

## 0. Punto de partida (lo que hay hoy)

| Pieza | Comportamiento actual | Consecuencia para Airflow |
|---|---|---|
| `pipeline.py` | Un proceso corre los 6 pasos en orden. El estado pasa en memoria (`summary`) y `notify` escribe `data/runs/run_<timestamp>.json` y llama al webhook opcional | Para correr un paso suelto hace falta pasar el estado entre procesos |
| `ingest/dnrpa.py` | Ya particiona por `periodo=AAAA-MM` y la partición sale de `tramite_fecha`. `write_partition` borra y reescribe, nunca hace append. **Pero** en cada corrida toma los últimos `months` períodos del dato, **borra las particiones fuera de esa ventana** y reconstruye la cuarentena entera | Reprocesar un mes viejo con el código actual borraría los meses posteriores. Hace falta un modo por período que no toque las otras particiones |
| `ingest/simulate_desarmadero.py` | Lee **todas** las particiones de `raw/dnrpa_bajas`, `random.Random(42)`, `as_of` derivado del dato y reconstruye `landing/` entero | Es determinista: con el mismo raw sale el mismo landing |
| `ingest/desarmadero.py` | Reconstruye `raw/desarmadero_*` y su cuarentena enteros | Es determinista |
| dbt | Las vistas y tablas se reconstruyen en cada `build`. `kpi_mercado_bajas` agrupa por `periodo` | Es determinista. El flag `periodo_posiblemente_incompleto` se calcula **solo sobre el último período** (`periodo = max(periodo)`) |
| `--simulate-outage` | Recorta el último día del desarmadero simulado y dispara la alerta de volumen **diaria** (`ingesta_desarmadero`) | El parámetro del DAG pasa por el mismo camino |
| CI | Un solo job: `pytest -q tests` y `python pipeline.py` | No se toca |

### Versiones verificadas (11-dic-2026)

| Componente | Versión | Fuente |
|---|---|---|
| Airflow estable | **3.4.1** (salió el 11-dic-2026; la anterior es 3.4.0, del 06-nov-2026) | PyPI `apache-airflow`, release notes oficiales |
| Python soportado | 3.11 a 3.14. Se usa **3.12**, igual que en CI | PyPI |
| docker-compose oficial | `https://airflow.apache.org/docs/apache-airflow/3.4.1/docker-compose.yaml`: CeleryExecutor con postgres, redis, api-server, scheduler, dag-processor, worker, triggerer, init y flower (opcional). Pide Compose v2.14 o superior y al menos 4 GB de RAM para Docker. UI en `localhost:8080` | Guía "Running Airflow in Docker" (3.4.1) |
| Constraints | `https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt` | Guía de instalación desde PyPI |
| `BashOperator` | `apache-airflow-providers-standard`: `from airflow.providers.standard.operators.bash import BashOperator`. `DAG` y `Param` vienen de `airflow.sdk` | Docs del provider y guía de upgrade a Airflow 3 |
| Cron | En Airflow 3, un string cron usa `CronTriggerTimetable` por defecto (`create_cron_data_intervals = False`): `logical_date` es el instante de disparo y el intervalo tiene longitud cero | Docs de timetables |
| Backfill | `airflow backfill create --dag-id … --from-date … --to-date … --max-active-runs 1 --reprocess-behavior completed`. También se lanza desde la UI (Trigger → Backfill) | Docs de backfill y referencia del CLI |

Como 3.4.1 salió hoy, se fija 3.4.1. Si la imagen `apache/airflow:3.4.1-python3.12` o el archivo
de constraints todavía no están publicados al implementar, se baja a 3.4.0 (ver riesgos).

---

## 1. DAG mensual: tareas, dependencias y reintentos

DAG `desguace_mensual` en `airflow/dags/desguace_mensual.py`. Es una cadena lineal con una tarea
por paso actual. Los nombres coinciden con los de los logs de `pipeline.py`:

```
ingesta_dnrpa → simulacion_desarmadero → ingesta_desarmadero → dbt_build → resumen_kpis → notificacion
                                         (contratos + cuarentena)                          (trigger_rule=all_done)
```

| Tarea | Reintentos | Espera | Timeout | Por qué |
|---|---|---|---|---|
| `ingesta_dnrpa` | **4** | 10 min, backoff exponencial, máx. 2 h | 30 min | El portal y la API CKAN se caen. El ZIP anual pesa varios MB |
| `simulacion_desarmadero` | 1 | 2 min | 15 min | Es determinista: si falla, casi seguro es un bug |
| `ingesta_desarmadero` | 1 | 2 min | 15 min | Ídem |
| `dbt_build` | 2 | 3 min | 30 min | Absorbe un lock transitorio de DuckDB |
| `resumen_kpis` | 2 | 1 min | 5 min | Solo lee |
| `notificacion` | **0** | n/a | 5 min | Sale con 1 cuando la corrida terminó en `FALLO`, para que el DAG quede en rojo. Reintentar eso solo repetiría el aviso por webhook (y en una corrida fallida llegarían 4 avisos). El resumen se escribe antes del webhook, así que una caída del webhook no pierde datos: la corrida queda en rojo y se ve en Airflow. *(Cambio de la fase 3: el plan original decía 3 reintentos.)* |

Configuración del DAG:

- `schedule=CronTriggerTimetable("0 6 15 * *", timezone="America/Argentina/Buenos_Aires")`
  (día 15 a las 06:00, hora de Buenos Aires, explícita para no depender de la zona horaria por
  defecto de la instalación) y `catchup=False`. El test del DAG verifica la expresión cron y la
  zona horaria.
- `max_active_runs=1` y `max_active_tasks=1` (ver punto 6).
- `notificacion` corre con `trigger_rule="all_done"` para avisar también cuando la corrida falla.
  Para que la corrida no quede en verde si un paso falló (en Airflow 3, la tarea hoja define el
  estado de la corrida), el paso `notificacion` **sale con código 1 cuando el estado agregado es
  `FALLO`**. Es el mismo contrato que tiene hoy `pipeline.py`: código distinto de cero si falla.

Parámetros (`airflow.sdk.Param`, editables al disparar desde la UI):

| Param | Default | Equivale a |
|---|---|---|
| `periodo` | `""` (se deriva de la fecha lógica) | `--periodo` |
| `source` | `remote` en Docker (variable de entorno `DESGUACE_SOURCE`, ver punto 7); `sample` en CI | `--source` |
| `periodos_relectura` | `null`: depende del tipo de corrida (punto 3) | `--relectura` |
| `simulate_outage` | `false` | `--simulate-outage` |
| `fail_on_volume_alert` | `false` | `--fail-on-volume-alert` |

## 2. Sin lógica duplicada: `pipeline.py --step`

Cada tarea del DAG es un `BashOperator` que ejecuta, con el Python del entorno del proyecto:

```
$DESGUACE_PYTHON pipeline.py --step <paso> --run-id <run_id> --periodo <AAAA-MM> [--source …] [--relectura N] [--simulate-outage] [--fail-on-volume-alert]
```

El DAG no contiene lógica de negocio: solo arma la línea de comando. Cambios **aditivos** en
`pipeline.py`:

- Opciones nuevas: `--step {ingesta_dnrpa, simulacion_desarmadero, ingesta_desarmadero, dbt_build, resumen_kpis, notificacion}`,
  `--run-id`, `--periodo AAAA-MM` y `--relectura N`.
- Los pasos de `main()` se mueven a una tabla ordenada `PASOS` (nombre → función que recibe
  `args` y los resultados previos). `main()` la recorre igual que hoy. `--step` ejecuta una sola
  entrada de la tabla. Las funciones son las mismas en los dos caminos: `step`, `run_dbt`,
  `kpi_summary`, `notify`, `dnrpa.run`, etc.
- Estado entre procesos: con `--step`, cada paso escribe `data/runs/<run_id>/<paso>.json` con
  `{"ok": true, "resultado": …}` o `{"ok": false, "error": …}`, y lee de ahí lo que necesita de
  los pasos anteriores. `notificacion` agrega esos archivos, calcula `estado` con la misma regla
  que hoy (`OK` / `OK_CON_ALERTAS` / `FALLO`; si falta un paso o tiene `ok: false`, el estado es
  `FALLO`) y escribe `data/runs/<run_id>/resumen.json`. Se usan archivos en lugar de XCom
  porque así el mismo mecanismo sirve desde la línea de comando y el proyecto no depende de
  Airflow.
- `run_id` se sanea a `[A-Za-z0-9_.-]`, porque los run_id de Airflow traen `:` y `+`, que no
  son válidos en NTFS.
- `dbt source freshness` sigue dentro del paso `dbt_build` cuando `source=remote`, igual que hoy.
- **Sin `--step` ni `--periodo`, el camino de ejecución es exactamente el actual**: mismos
  pasos, mismos logs, mismo `run_<timestamp>.json` y mismo código de salida.

## 3. Del período del DAG al período DNRPA

**Mapeo.** Con `CronTriggerTimetable`, `logical_date` es el instante de disparo (el 15 del mes
M). El período objetivo es **el mes anterior (M-1)**:

```
base    = dag_run.logical_date or dag_run.run_after   # logical_date puede ser None (punto siguiente)
periodo = params.periodo                    si viene informado
        = (base − 1 mes).strftime("%Y-%m")   si no
```

**`logical_date` puede ser `None`.** En Airflow 3, una corrida disparada a mano o por la API
puede no tener `logical_date`. Por eso la macro usa `dag_run.logical_date or dag_run.run_after`,
y `run_after` siempre está. Antes de calcular el mes, la fecha base se convierte a
`America/Argentina/Buenos_Aires`.

Una corrida manual sin `periodo` procesa el mes anterior al momento en que se dispara. Un
backfill del 15-ago al 15-oct procesa julio, agosto y septiembre. Se usa CronTrigger y no
CronDataInterval porque la DNRPA publica con atraso y un "intervalo de datos" no tiene un
significado útil acá; además así el mapeo queda en una sola línea. El cálculo es una función
pura del DAG, `periodo_objetivo(dag_run, params)`, que se registra en `user_defined_macros`.
Tests unitarios:

- `logical_date=2026-12-15` → `2026-11`.
- `logical_date=2026-01-15` → `2025-12` (cruce de año).
- `logical_date=None`, `run_after=2026-03-02` → `2026-02`.
- Si viene `params.periodo`, tiene prioridad.

**Relectura según el tipo de corrida.** Función pura `arg_relectura(dag_run)`:

| Caso | Valor | Cómo se pasa |
|---|---|---|
| `periodos_relectura` viene en `dag_run.conf` | ese valor | `--relectura N` |
| Corrida programada (`run_type == "scheduled"`) | `ingesta.periodos_relectura` del YAML (2) | no se pasa la opción, así `pipeline.py` usa el YAML y el DAG no lee configuración del proyecto |
| Backfill o manual | 0 | `--relectura 0` |

Hay un test por cada una de las tres ramas. Con esto, un backfill o un reproceso manual tocan
solo el período pedido, salvo que se pida otra cosa en el conf.

**Particionado.** La ingesta ya particiona por período. Falta un **modo por período** en
`dnrpa.run`, que se activa solo si se pasa `periodo`:

1. Períodos a escribir: `objetivo` y los `N` anteriores, con `N = periodos_relectura`
   (default 2 en `config/supuestos.yml`, clave nueva `ingesta.periodos_relectura`).
2. Lectura: con `sample`, los CSV de la muestra. Con `remote`, los ZIP de los años que cubren
   esos períodos, reutilizando `_read_zip` (función nueva `read_remote_periodos`). Si el ZIP del
   año objetivo no está publicado (típico en enero), se registra una advertencia y se siguen
   procesando los períodos de relectura del año anterior.
3. Contratos: el mismo `validate_dnrpa`.
4. Escritura: `write_partition` **solo** para esos períodos (reemplaza, nunca agrega). **No se
   borra ninguna otra partición**, salvo la poda de ventana: se eliminan las particiones más
   viejas que `max(periodo en disco) − meses_dnrpa + 1`, que es la misma regla de los 12 meses
   de hoy. Si el período pedido queda fuera de esa ventana, se rechaza con un error claro en
   lugar de escribirlo y podarlo a continuación.
5. Cuarentena: `quarantine/dnrpa_bajas/periodo=<objetivo>`, que se reemplaza al reprocesar. En el
   modo por defecto sigue igual que hoy.
6. Si el período objetivo llega con 0 filas (todavía no publicado), no falla: se registra
   `periodo_no_publicado` en el resultado y la corrida termina `OK_CON_ALERTAS`. La relectura de
   los meses siguientes lo vuelve a buscar.
7. El resultado agrega `conteos_previos` y `conteos` por período, para ver en el resumen
   cuántas filas sumó un mes al releerse.

**Una sola fuente por lake** *(cambio de la fase 4)*. Como el modo por período no toca las
otras particiones, alternar `sample` y `remote` sobre el mismo directorio de datos mezclaba
fuentes. Pasó en la prueba en Docker: noviembre quedó con datos reales y agosto a octubre con
la muestra. Ahora `raw/dnrpa_bajas/_fuente.txt` registra la fuente. El modo por período se
niega a escribir si es otra (`FuenteDistinta`) y explica cómo reconstruir. El modo por defecto
reconstruye la ventana entera y actualiza la marca. Ni pyarrow ni el glob de dbt leen archivos
que empiezan con `_`.

Para no duplicar código, el cálculo de la alerta de volumen mensual se extrae a una función
pura, `alertas_volumen_mensual(df, periodos, umbral)`, que usan los dos modos. Compara el
**último período de la lista** contra el promedio de los anteriores de esa misma lista. En el
modo por defecto la lista es la ventana, igual que hoy, así que es un refactor sin cambio de
comportamiento.

**Alerta en el modo por período.** Se evalúa **el período objetivo contra los períodos
anteriores a él dentro de la ventana**, no contra el último período en disco. La lista que
recibe la función es `[p en disco, dentro de la ventana, con p <= objetivo]` y el objetivo
queda último. Hacen falta al menos 2 períodos anteriores, igual que hoy (`len >= 3`).
Ejemplo: al reprocesar 2026-08 con 2026-09 y 2026-10 en disco, agosto se compara contra junio
y julio, y nunca contra septiembre u octubre. Test: con 2026-09 y 2026-10 normales en disco, un
2026-08 recortado dispara la alerta con `periodo == "2026-08"`. Con 2026-08 normal y 2026-10
recortado en disco, reprocesar 2026-08 no dispara nada.

## 4. Períodos incompletos (ej. octubre 2026)

Se reutiliza lo que ya existe y no se toca la lógica de negocio:

- `calidad.umbral_caida_volumen_mensual` (0.30) ya alimenta la alerta de ingesta
  (`dnrpa.run`) y el flag `periodo_posiblemente_incompleto` de `kpi_mercado_bajas` (vía
  `umbral_periodo_incompleto` en `run_dbt`). `resumen_kpis` ya excluye los períodos marcados y
  los lista en `mercado_periodos_excluidos`.
- **Cómo se reprocesa.** Cada corrida mensual relee el objetivo y los `periodos_relectura`
  anteriores (default 2). Un mes se relee entonces en 3 corridas seguidas, hasta unos 3,5 meses
  después de cerrado, lo que cubre el atraso observado (en diciembre, octubre todavía parece
  incompleto). Ejemplo: la corrida del 15-dic procesa noviembre y relee octubre y septiembre.
- Si un mes sigue incompleto después de eso, se reprocesa a mano disparando el DAG con
  `periodo=2026-10` o lanzando un backfill.
- El resumen de la corrida incluye `mercado_periodos_excluidos` y los conteos antes y después
  de la relectura. La notificación los muestra.

Limitación conocida, que no se cambia porque es lógica de modelos: el flag solo evalúa el
**último** período. Si llega noviembre, octubre deja de estar marcado aunque siga incompleto.
La relectura es lo que corrige el dato. Se documenta en riesgos.

## 5. Backfill sin efectos colaterales

- **Sin duplicados.** Cada período se escribe con borrado y reescritura de su partición, nunca
  con append. La simulación, la ingesta del desarmadero y dbt reconstruyen todo. Reprocesar dos
  veces el mismo período con el mismo dato de origen deja el mismo raw y los mismos KPIs.
- **Los demás meses no cambian.** En el modo por período no se toca ninguna partición fuera de
  `objetivo` + relectura. Las filas de `kpi_mercado_bajas` (que es dato real y agrupa por
  período) de otros meses quedan idénticas.
- **Matiz que hay que asumir.** Los KPIs simulados (rotación, recupero por vehículo, stock) son
  **globales**: el simulador toma vehículos de todas las bajas con una sola semilla. Si un
  reproceso cambia el dato de un mes (octubre se completa), la simulación cambia entera. Eso es
  correcto, porque el insumo cambió. Lo que se garantiza es: **mismo raw → mismos KPIs**, sin
  importar el orden ni la cantidad de veces que se procese.
- Un backfill o un reproceso manual usan relectura 0 por defecto (punto 3), así que tocan solo
  el período pedido. Se lanzan con `--max-active-runs 1`.
- **El backfill solo vale dentro de la ventana de `meses_dnrpa`** (12 meses contados desde el
  período más nuevo en disco). Para cargar historia, primero se amplía `ingesta.meses_dnrpa` en
  `config/supuestos.yml` (por ejemplo a 36) y después se lanza el backfill del rango. Con
  `remote`, cada período baja el ZIP anual de su año. El README lo explica (punto 9).

## 6. DuckDB: un solo escritor

- `max_active_runs=1` y `max_active_tasks=1` en el DAG, más una cadena lineal: dentro de
  Airflow nunca hay dos tareas de este DAG en paralelo. Eso cubre `warehouse.duckdb` y también
  la escritura de Parquet en `raw/`.
- Cada tarea es un **proceso aparte** (BashOperator → `python pipeline.py --step`): cuando el
  proceso termina, la conexión se cierra seguro. `kpi_summary` ya cierra en `finally`.
- **Pool `desguace_lake` de 1 slot en todas las tareas** *(cambio de la fase 4)*. La prueba en
  Docker mostró que en Airflow 3 **las corridas de backfill no cuentan para `max_active_runs`**:
  un backfill corrió a la vez que la corrida programada, se intercalaron sus tareas y el
  `dbt_build` del backfill chocó con el lock de DuckDB (`Could not set lock on file`). Todas
  las tareas escriben en el lake (`raw/`, `landing/` o `warehouse.duckdb`), así que el pool las
  serializa a todas, sea cual sea el tipo de corrida. Lo crea `airflow-init` y, en CI, el job
  `dag`. Además, la prioridad es absoluta y crece a lo largo de la cadena: cuando se libera el
  slot, una corrida ya empezada le gana a la primera tarea de otra. Con el pool, una corrida
  manual y un backfill de 2 meses lanzados a la vez corrieron en serie y sin intercalarse.
- **CLI y DAG no comparten el warehouse.** En Docker, los datos van a un volumen propio (ver
  punto 7). Correr `python pipeline.py` en Windows mientras el DAG corre no choca.

## 7. Entorno: Docker Compose en Windows y aislamiento de dependencias

Archivos nuevos en `airflow/`:

- `airflow/Dockerfile`:
  ```dockerfile
  FROM apache/airflow:3.4.1-python3.12
  COPY requirements.txt /tmp/requirements-desguace.txt
  RUN python -m venv /opt/desguace-venv \
   && /opt/desguace-venv/bin/pip install --no-cache-dir -r /tmp/requirements-desguace.txt
  ```
  **Aislamiento:** Airflow queda en su entorno, con las constraints de la imagen, y dbt, pandas y
  duckdb quedan en `/opt/desguace-venv`, con las versiones fijadas en `requirements.txt`. El DAG
  no importa nada del proyecto: solo lanza `/opt/desguace-venv/bin/python`. No se instala
  `requirements.txt` sobre el Airflow de la imagen ni se usa `_PIP_ADDITIONAL_REQUIREMENTS`.
- `airflow/docker-compose.yaml`: **se deriva del oficial de 3.4.1**, con estos cambios
  documentados en el encabezado del archivo:
  - `LocalExecutor` en lugar de Celery: se quitan `redis`, `airflow-worker` y `flower`. Se quita
    `airflow-triggerer` porque no hay operadores diferibles. Quedan `postgres`, `airflow-init`,
    `airflow-api-server`, `airflow-scheduler` y `airflow-dag-processor`, lo que alcanza para
    unos 4 GB de RAM en Docker Desktop.
  - `build: .` en lugar de `image:`.
  - Repo montado en `/opt/desguace` **en solo lectura** (`:ro`) y
    `AIRFLOW__CORE__DAGS_FOLDER=/opt/desguace/airflow/dags`. Para que nada intente escribir
    dentro del repo:
    - `DBT_SEND_ANONYMOUS_USAGE_STATS=false`: dbt no crea `.user.yml` en el directorio de
      perfiles.
    - `PYTHONDONTWRITEBYTECODE=1`: Python no crea `__pycache__/` en `ingest/`.
    - `DBT_TARGET_PATH` y `DBT_LOG_PATH` apuntan al volumen.
  - **Datos en un volumen nombrado** (`desguace-data` → `/opt/desguace-data`,
    `DESGUACE_DATA_DIR=/opt/desguace-data`). Motivo: los bind mounts de Windows tienen problemas
    conocidos de rendimiento y de bloqueo de archivos, y separa los datos del DAG de los de la
    línea de comando. `DBT_TARGET_PATH` y `DBT_LOG_PATH` también apuntan fuera del repo.
  - `DESGUACE_PYTHON=/opt/desguace-venv/bin/python`, `DESGUACE_HOME=/opt/desguace`,
    `DESGUACE_SOURCE=${DESGUACE_SOURCE:-remote}` y `DESGUACE_WEBHOOK_URL=${DESGUACE_WEBHOOK_URL:-}`.
  - **Sin credenciales con default**: `POSTGRES_PASSWORD`, `_AIRFLOW_WWW_USER_USERNAME` y
    `_AIRFLOW_WWW_USER_PASSWORD` se declaran con `${VAR:?definila en airflow/.env}`, así que
    Compose falla con un mensaje claro si faltan.
- `airflow/.env.example`: `AIRFLOW_UID=50000` (lo que indica la guía oficial fuera de Linux),
  marcadores para usuario, contraseña y postgres con la instrucción de cambiarlos,
  `DESGUACE_SOURCE=remote` (con un comentario que explica que `sample` corre sin internet
  sobre la muestra del repo, para probar el DAG) y `DESGUACE_WEBHOOK_URL=` vacío. El CI sigue
  usando `sample`. El `.env` real ya está en
  `.gitignore` (el patrón `.env` vale para cualquier carpeta).
- `.gitattributes`: `*.sh`, `Dockerfile` y `*.yaml` con `eol=lf`, para que un clon en Windows
  con `core.autocrlf` no rompa la imagen.
- `.gitignore`: se suma `airflow/logs/`.

Cambio aditivo en `ingest/common.py` para usar el volumen:

```python
DATA = Path(os.getenv("DESGUACE_DATA_DIR") or ROOT / "data")
SAMPLE = ROOT / "data" / "sample"      # la muestra versionada sigue en el repo
```

Sin la variable, todo queda igual que hoy. `run_dbt` ya hace `setdefault("DESGUACE_DATA_DIR", DATA)`
y `profiles.yml` y `_sources.yml` ya leen esa variable, así que dbt usa la misma ruta. Hay que
ajustar `notify`, que hoy hace `out.relative_to(ROOT)` y fallaría si `DATA` queda fuera del repo:
loguea la ruta relativa si se puede y la absoluta si no. También se revisa `docs/make_charts.py`.

**Carga inicial** *(agregado en la fase 4)*. Con el volumen vacío, la primera corrida
programada cargaría solo 3 meses (el pedido y 2 de relectura), no los 12 de la ventana. Por eso,
antes de activar el DAG, se carga la ventana completa una vez con `pipeline.py` sin `--periodo`
dentro del contenedor (ver README).

Uso en Windows (Docker Desktop con WSL2, al menos 4 GB):

```powershell
copy airflow\.env.example airflow\.env   # y editar contraseñas
docker compose -f airflow/docker-compose.yaml up airflow-init
docker compose -f airflow/docker-compose.yaml up -d
# UI: http://localhost:8080 → desguace_mensual → Trigger con {"periodo": "2026-10"}
```

## 8. CI

El job `test` **no se toca**. Se suma un job `dag` independiente, sin servicios:

1. Python 3.12 y un venv con `apache-airflow==3.4.1` más el constraints oficial y `pytest`.
   **No** se instala `requirements.txt` en ese venv: el job también prueba que el DAG se
   importa sin dependencias del proyecto.
2. `pytest -q airflow/tests`. Los tests del DAG viven fuera de `tests/` para que el job actual
   no intente importar Airflow. Comprueban:
   - `DagBag(include_examples=False)` sin `import_errors`.
   - Los ids de tarea y la cadena exacta de dependencias.
   - Reintentos, timeouts y `trigger_rule` de `notificacion`.
   - `max_active_runs == max_active_tasks == 1`, `catchup is False` y el schedule.
   - Que el comando renderizado de cada tarea contenga `--step <paso>` y `--run-id`.
   - `CronTriggerTimetable` con `"0 6 15 * *"` y `America/Argentina/Buenos_Aires`.
   - `periodo_objetivo`: diciembre → noviembre, enero → diciembre del año anterior,
     `logical_date=None` → usa `run_after`, y `periodo` explícito con prioridad.
   - `arg_relectura`: las tres ramas (conf, programada, backfill o manual).
3. Prueba de punta a punta sin servicios: otro venv con `requirements.txt`, `airflow db migrate`
   sobre SQLite y `DESGUACE_PYTHON` apuntando a ese venv. Después:
   - `python pipeline.py` → KPIs de referencia (A).
   - `airflow dags test desguace_mensual -c '{"periodo": "2026-10"}'` dos veces → B y C.
   - Ídem con `"simulate_outage": true` → D.
   - `airflow/tests/e2e_check.py` exige `A == B == C`, que D tenga `alertas_volumen` no vacío y
     estado `OK_CON_ALERTAS`, y que el mismo período con `fail_on_volume_alert` falle.

   Con la muestra, `periodo=2026-10` y relectura 2 escriben las mismas particiones (08, 09 y 10)
   que la línea de comando, por eso A tiene que coincidir con B.

## 9. READMEs

En `README.md` y `README.es.md`, después de Quickstart:

- **"Run with Airflow (optional)" / "Correr con Airflow (opcional)"**: requisitos (Docker
  Desktop con WSL2, al menos 4 GB), los comandos del punto 7, cómo disparar un período, cómo
  hacer backfill (UI y CLI) y dónde quedan los datos (volumen `desguace-data`, cómo sacar el
  warehouse con `docker compose cp`). Aclara que **el backfill solo vale dentro de la ventana de
  `ingesta.meses_dnrpa`** y explica cómo ampliarla para cargar historia: subir `meses_dnrpa` y
  después lanzar el backfill del rango.
- **"Why Airflow here" / "Por qué Airflow acá"**: no es por volumen. Es porque la DNRPA
  publica por mes y a veces incompleto, la descarga falla y hace falta reprocesar un mes puntual.
  Tabla de cuándo conviene cada forma:

  | Situación | `python pipeline.py` | Airflow |
  |---|---|---|
  | Probar el proyecto, CI, cambiar un supuesto y ver el efecto | ✅ | |
  | Corrida mensual programada con reintentos de descarga | | ✅ |
  | Reprocesar un mes o un rango (backfill) con historial de corridas | `--periodo` (sin historial) | ✅ |
  | Sin Docker o con poca RAM | ✅ | |

- La tabla de arquitectura suma "Orchestration (optional): Airflow 3.4". En "Next steps" se
  reemplaza "Move `pipeline.py` to Prefect or Dagster…" por algo coherente con este cambio.

## 10. Archivos, fases, criterios de aceptación y riesgos

### Archivos

| Archivo | Acción | Fase |
|---|---|---|
| `docs/airflow_plan.md` | crear | 1 |
| `pipeline.py` | modificar (aditivo: `--step`, `--run-id`, `--periodo`, `--relectura`, tabla `PASOS`) | 2 |
| `ingest/dnrpa.py` | modificar (modo por período, `read_remote_periodos`, `alertas_volumen_mensual`) | 2 |
| `config/supuestos.yml` | sumar `ingesta.periodos_relectura: 2` | 2 |
| `tests/test_dnrpa_periodo.py` | crear (con `tmp_path` y monkeypatch de rutas, sin red ni `data/`) | 2 |
| `tests/test_pipeline_steps.py` | crear (agregación de estado y saneo de `run_id`) | 2 |
| `airflow/dags/desguace_mensual.py` | crear | 3 |
| `airflow/tests/test_dag.py`, `airflow/tests/e2e_check.py` | crear | 3 |
| `.github/workflows/ci.yml` | sumar el job `dag` (el job `test` no cambia) | 3 |
| `ingest/common.py` | modificar (aditivo: `DESGUACE_DATA_DIR`, `SAMPLE` fijo en el repo) | 4 |
| `pipeline.py` (`notify`) | ruta del log robusta a `DATA` fuera del repo | 4 |
| `airflow/Dockerfile`, `airflow/docker-compose.yaml`, `airflow/.env.example` | crear | 4 |
| `.gitattributes`, `.dockerignore` | crear (los logs de Airflow van a un volumen, así que no hace falta sumar nada a `.gitignore`) | 4 |
| `ingest/dnrpa.py`, `tests/test_dnrpa_periodo.py` | marca de fuente (`_fuente.txt`, `FuenteDistinta`) | 4 |
| `airflow/dags/desguace_mensual.py`, `airflow/tests/test_dag.py`, `.github/workflows/ci.yml` | pool `desguace_lake` | 4 |
| `README.md`, `README.es.md` | sumar secciones | 5 |

### Fases y criterios de aceptación

Cada fase es **un commit** con `git add` de rutas explícitas, con `pytest -q tests` y
`python pipeline.py` en verde antes de commitear.

**Fase 1: plan** (este documento). Aceptación: lo aprobás.

**Fase 2: pasos sueltos y período en `pipeline.py` / `dnrpa.py`.**
- Antes de tocar nada se guarda la línea de base: KPIs de `python pipeline.py` y de
  `--simulate-outage` sobre la muestra.
- `python pipeline.py`, `--simulate-outage` y `--source remote` se comportan igual que antes y
  dan **KPIs idénticos** a la línea de base. `remote` se prueba a mano porque necesita red.
- La secuencia de `--step` con el mismo `--run-id` da los mismos KPIs que la corrida completa.
- `--periodo 2026-09` dos veces deja particiones con contenido idéntico (hash) y KPIs idénticos.
- Con un origen modificado solo en 2026-09 y `--relectura 0`, la partición de 2026-08 y la de
  2026-10 no se reescriben y sus filas de `kpi_mercado_bajas` no cambian (test).
- Un período fuera de la ventana se rechaza con un error claro.
- Alerta en el modo por período: el objetivo se compara solo contra los períodos anteriores a
  él dentro de la ventana (test del punto 3).

**Fase 3: DAG y CI.**
- `pytest -q airflow/tests` en verde en un venv que solo tiene Airflow.
- `airflow dags test` sobre la muestra corre de punta a punta. Los KPIs coinciden con la línea
  de comando y son idénticos en dos corridas del mismo período.
- `simulate_outage=true` dispara la alerta dentro del DAG: `OK_CON_ALERTAS` y `alertas_volumen`
  en el resumen. Con `fail_on_volume_alert=true`, la corrida queda fallida y `notificacion`
  igual avisa.
- CI en verde con los jobs `test` (sin cambios) y `dag`.

**Fase 4: Docker Compose.**
- En Windows: `up airflow-init` y `up -d` levantan, el DAG aparece sin errores de importación,
  una corrida con `periodo=2026-10` termina en verde y un backfill de 2 meses con
  `--max-active-runs 1` corre en serie.
- Sin `airflow/.env`, Compose falla con un mensaje claro y no usa contraseñas por defecto.
- **dbt no intenta escribir dentro de `/opt/desguace`**: con el repo montado `:ro`, una
  corrida completa termina sin errores de "Read-only file system". Después se verifica que no
  existan `dbt_desguace/target/`, `dbt_desguace/logs/`, `dbt_desguace/.user.yml` ni
  `ingest/__pycache__/` creados por el contenedor.
- Con `DESGUACE_WEBHOOK_URL` vacía no hay llamada de red. Con un valor, llega el mensaje.
- Sin `DESGUACE_DATA_DIR`, la línea de comando sigue escribiendo en `data/`.

**Fase 5: READMEs.** Las dos secciones nuevas en ambos idiomas, coherentes entre sí. Los
comandos copiados de los READMEs funcionan tal cual.

### Riesgos

| Riesgo | Mitigación |
|---|---|
| 3.4.1 salió hoy: puede faltar la imagen `-python3.12` o el archivo de constraints | Se verifica al empezar la fase 3. Si falta, se baja a 3.4.0 en todos lados (Dockerfile, CI, README) |
| `logical_date` es `None` en corridas manuales o por API | La macro usa `dag_run.logical_date or dag_run.run_after`, con test del caso `None` |
| No queda claro si `dags test` necesita `db migrate` | El job corre `airflow db migrate` igual |
| Bind mounts de Windows lentos o con locks raros para DuckDB | Datos en un volumen nombrado (`DESGUACE_DATA_DIR`). Se recomienda, aunque no se exige, clonar dentro de WSL |
| CRLF en Windows rompe scripts o el Dockerfile | `.gitattributes` con `eol=lf` |
| El flag de incompletitud solo mira el último período (lógica de modelos, fuera de alcance) | Relectura de N períodos en cada corrida y reproceso manual. Se documenta |
| Cambiar el dato de un mes mueve todos los KPIs simulados | Comportamiento esperado: se documenta. La garantía es "mismo raw → mismos KPIs" |
| La refactorización de `main()` cambia sin querer logs o salidas | Línea de base de KPIs antes de la fase 2 y comparación en cada fase |
| Si el webhook falla, falla `notificacion` | El resumen se escribe **antes** del webhook. `notificacion` no reintenta (evita avisos duplicados): la corrida queda en rojo y se ve en Airflow |
| Archivos de estado viejos en `data/runs/<run_id>/` al limpiar y re-ejecutar una corrida | Cada paso sobrescribe su archivo. Un paso que falla escribe `ok: false` y el estado da `FALLO` |
| Airflow pide mínimo 4 GB y Docker Desktop puede tener menos | Compose reducido (LocalExecutor, sin redis, worker ni triggerer) y requisito explícito en el README |
| Alguien corre `pipeline.py` sobre el mismo warehouse que el DAG | Directorios de datos separados por diseño |
| Un backfill corre en paralelo con las corridas programadas (no cuenta para `max_active_runs`) | Pool `desguace_lake` de 1 slot en todas las tareas (visto y corregido en la fase 4) |
| Lake con particiones de `sample` y `remote` mezcladas | Marca `_fuente.txt` y error `FuenteDistinta` en el modo por período |
| Lake vacío: la primera corrida programada carga solo 3 meses | Carga inicial documentada con `pipeline.py` sin `--periodo` |
