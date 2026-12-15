# desguace-analytics

[![ci](https://github.com/MatiasMaher78/desguace-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/MatiasMaher78/desguace-analytics/actions/workflows/ci.yml)

**TL;DR:** a vehicle dismantler makes money on a few parts and loses it on many. This project
takes official Argentine vehicle-deregistration data and tells the yard which parts are worth
dismantling, how much stock is sitting idle and which cars are worth buying, while automatically
checking that the dismantling law is followed.

**Key finding (real data, snapshot as of Dec 9, 2026):** from November 2025 to September 2026, **53.6%** of Argentina's car
deregistrations went through legal parts recovery. In Entre Ríos it was **36.9%**
(out of 971 deregistrations in total). Source: DNRPA, [datos.jus.gob.ar](https://datos.jus.gob.ar/dataset/bajas-de-autos).
October 2026 is excluded because the published data looks incomplete.

![% of deregistrations with parts recovery by province](docs/img/recupero_por_provincia_en.png)

![Expected margin per dismantled part](docs/img/margen_por_autoparte_en.png)

**Auto-parts recovery analytics for a licensed Argentine vehicle dismantler: a local, zero-cost ELT pipeline built with Python, Parquet, DuckDB and dbt.**

🇪🇸 [Leer en español](README.es.md)

> It answers four business questions a dismantler owner actually asks, and it enforces the rules of Argentina's dismantling law (Ley 25.761 and Decreto 536/2025) as automated data tests.

---

## The problem

In Argentina, a vehicle deregistered *with parts recovery* can only be dismantled by a yard registered with the national registry (RUDAC). Each recovered part needs an official ID code, the code has to appear on the sales invoice, and only the parts on a 30-item legal list can be resold.

A dismantler makes money on a few parts and loses it on many others: dismantling labour, shelf space and parts that never sell. This project turns the yard's daily operation into four answers:

| # | Question | Model |
|---|---|---|
| 1 | How much of the market goes through the legal parts-recovery channel, by province? | `kpi_mercado_bajas` (**real DNRPA data**) |
| 2 | Which parts are worth dismantling, and which should go straight to the compactor? | `kpi_rotacion_autopartes` |
| 3 | How much capital is sitting unsold on the shelves? | `fct_piezas_recuperadas` |
| 4 | Which vehicles are worth buying? How much do we recover per vehicle, by age? | `kpi_recupero_por_vehiculo` |

## Architecture

```mermaid
flowchart LR
    A[DNRPA open data<br/>monthly deregistrations CSV] -->|ingest/dnrpa.py| B[(raw/dnrpa_bajas<br/>periodo=YYYY-MM)]
    B -->|real vehicles with<br/>parts-recovery deregistration| C[Dismantler simulator<br/>daily JSON events]
    C -->|ingest/desarmadero.py<br/>contracts + quarantine<br/>+ volume alert| D[(raw/desarmadero_*<br/>dt=YYYY-MM-DD)]
    C -.->|rejected records| Q[(quarantine/)]
    B --> E[dbt + DuckDB]
    D --> E
    E --> F[staging → star schema → KPIs<br/>38 tests]
    F --> G[run summary JSON<br/>+ optional webhook]
```

| Layer | Tooling | Notes |
|---|---|---|
| Ingestion | Python, pandas | Idempotent Hive-style partitions; re-running a day replaces it instead of duplicating it |
| Storage | Parquet on local disk | Laid out like an object-storage data lake |
| Compute | DuckDB | Queries the Parquet files in place, no database server needed |
| Transformation | dbt-duckdb | staging → marts (star schema) → kpis |
| Quality | Python contracts + dbt tests | Quarantine, cascading rejection, volume monitoring, legal rules |
| Orchestration | `pipeline.py` | One command, structured JSON logs, non-zero exit code on failure |
| Orchestration (optional) | Airflow 3.4 + Docker Compose | Monthly DAG, one task per step, download retries, per-period reprocessing and backfill |

## Data: what is real and what is simulated

| Source | Status | Why |
|---|---|---|
| **DNRPA – Bajas de autos** (datos.jus.gob.ar) | ✅ Real, public, monthly | Every definitive deregistration in Argentina: type, date, make, model, model year, province |
| **Legal parts list** (Annex, Decreto 536/2025) | ✅ Real | The 30 recoverable parts, including their restrictions (doors without hinges, engine internals not split, etc.) |
| **Dismantler operation** | 🧪 Simulated | No dismantler publishes its inventory. The simulator uses **real vehicles taken from the DNRPA data** as its input |
| **Prices, weights, labour hours** | 🧪 Estimates | Documented in `config/supuestos.yml` and the seed CSV, and editable; the 6 highest-margin parts were checked against MercadoLibre Argentina listings (Dec 2026); 4 prices adjusted |

The repo ships a **synthetic sample that uses the exact DNRPA schema**, so it runs offline. Use `--source remote` to download the real files.

## Quickstart (Windows, macOS, Linux)

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows  |  source .venv/bin/activate (macOS/Linux)
pip install -r requirements.txt

python pipeline.py                    # offline sample
python pipeline.py --source remote    # real DNRPA data
python pipeline.py --simulate-outage  # see the volume alert fire
python pipeline.py --periodo 2026-09  # reprocess a single month (idempotent)
```

The output is `data/warehouse.duckdb`. The four business queries are in `dbt_desguace/analyses/preguntas_de_negocio.sql`.

## Run with Airflow (optional)

`python pipeline.py` is still the main way to run the project. Airflow orchestrates exactly the same steps: the `desguace_mensual` DAG has one task per step (DNRPA ingestion → simulation → contracts and quarantine → `dbt build` → KPIs → notification). Each task runs `pipeline.py --step <step>` in the project's own Python environment, separate from Airflow's, so there is no duplicated logic and no version clash between dbt, pandas and Airflow.

**Requirements:** Docker Desktop (with WSL2 on Windows) with at least 4 GB of memory, and Docker Compose v2.14 or later.

**1. Configure.** Copy the example and fill in the passwords and the two keys. The file includes the commands to generate them:

```powershell
copy airflow\.env.example airflow\.env      # macOS/Linux: cp airflow/.env.example airflow/.env
```

`airflow/.env` is not versioned and there are no default credentials: if a value is missing, Compose refuses to start and names it.

**2. Start.** From the repo root:

```bash
docker compose -f airflow/docker-compose.yaml up airflow-init
docker compose -f airflow/docker-compose.yaml up -d
```

The UI is at http://localhost:8080; log in with `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` from your `.env`. It runs the api-server, scheduler, dag-processor and Postgres, with the LocalExecutor. The repo is mounted read-only, and generated data goes to the `desguace-data` volume, separate from your local `data/`.

**3. Initial load (once, with an empty volume).** Each DAG run processes one month and re-reads the 2 before it. Starting from an empty volume, the first run would load only 3 months instead of the 12-month window. So load the full window once with `pipeline.py` without `--periodo`:

```bash
docker compose -f airflow/docker-compose.yaml exec -w /opt/desguace airflow-scheduler /opt/desguace-venv/bin/python pipeline.py --source remote
```

Use the same source you set in `DESGUACE_SOURCE`. In Git Bash, prefix the command with `MSYS_NO_PATHCONV=1` so that `/opt/desguace` is not turned into a Windows path.

**4. Unpause the DAG.** It is created paused. Unpause it from the UI or with:

```bash
docker compose -f airflow/docker-compose.yaml exec airflow-scheduler airflow dags unpause desguace_mensual
```

It runs on the 15th of each month at 06:00 (Buenos Aires time). It processes the previous month and re-reads the 2 before it (`ingesta.periodos_relectura`).

**Reprocess one month.** From the UI, *Trigger* with `{"periodo": "2026-10"}`, or:

```bash
docker compose -f airflow/docker-compose.yaml exec airflow-scheduler airflow dags trigger desguace_mensual --conf '{"periodo": "2026-10"}'
```

Manual and backfill runs rewrite **only** the requested partition. To re-read earlier months too, add `"periodos_relectura": 2`. Reprocessing the same month with the same source data gives the same KPIs, with no duplicated rows.

**Backfill.** From the UI (*Trigger → Backfill*) or the command line, always with `--max-active-runs 1`:

```bash
docker compose -f airflow/docker-compose.yaml exec airflow-scheduler airflow backfill create --dag-id desguace_mensual --from-date 2026-09-01 --to-date 2026-10-31 --max-active-runs 1 --reprocess-behavior completed
```

Each 15th in the range is one run that processes the previous month: the example reprocesses 2026-08 and 2026-09. **Backfill only works inside the `ingesta.meses_dnrpa` window**: the 12 months counted back from the newest period on disk. An older period is rejected with an error. To load history, first raise `meses_dnrpa` in `config/supuestos.yml` (to 36, say), then run the backfill for the range. With `remote`, each period downloads the yearly ZIP for its year.

**One source per volume.** `sample` and `remote` are never mixed. Ingestion records the source in `raw/dnrpa_bajas/_fuente.txt`, and reprocessing a period with the other source fails with `FuenteDistinta` instead of leaving real months next to sample months. To switch sources, repeat the initial load from step 3 with the new one: it rebuilds the whole window. To try the DAG offline, set `DESGUACE_SOURCE=sample`, run the initial load with `--source sample` and trigger `{"periodo": "2026-10"}`.

**Where the results are.** Each run writes `/opt/desguace-data/runs/<run_id>/resumen.json` in the volume. To copy the warehouse out:

```bash
docker compose -f airflow/docker-compose.yaml cp airflow-scheduler:/opt/desguace-data/warehouse.duckdb ./warehouse-airflow.duckdb
```

To stop: `docker compose -f airflow/docker-compose.yaml down`. Adding `-v` also deletes the volumes: the data and Airflow's database.

## Why Airflow here

Not because of volume: there are about 3,000 deregistrations a month, and `pipeline.py` processes them in seconds. It is because of how the source publishes:

- **The DNRPA publishes monthly, and the latest month is often incomplete.** Every scheduled run re-reads the 2 previous months, and ingestion records in the run summary how many rows each month had before and after.
- **The download fails.** The `ingesta_dnrpa` task gets 4 retries with exponential backoff (from 10 minutes up to 2 hours) without touching the rest of the pipeline.
- **A single month has to be reprocessable.** The period is a parameter, the partition is replaced (never appended to), and backfills are recorded with their run history.

**Known limit of the `periodo_posiblemente_incompleto` flag.** `kpi_mercado_bajas` flags a period as possibly incomplete when its deregistrations with parts recovery drop by more than `umbral_caida_volumen_mensual` (30%) against the average of the earlier periods, and the KPI summary excludes it. But the flag **only checks the latest period**. A real example: in December 2026 the DNRPA had already published November with 1,623 deregistrations against an average of 3,184 (−49%), and only 174 with parts recovery against 1,661 (−89.5%). November is flagged and excluded. Once December is published, November is no longer the latest period and the flag stops marking it, even if it is still incomplete. Re-reading makes up for this: the January 15 run processes December and re-reads November and October, so November comes in with whatever the DNRPA has filled in by then. If it is still incomplete after three runs, reprocess it by hand with `{"periodo": "2026-11"}`.

**A single writer: the `desguace_lake` pool.** DuckDB allows only one process writing to `warehouse.duckdb`, and every task writes to the lake. The DAG has `max_active_runs=1`, but in Airflow 3 **backfill runs do not count towards that limit**. In testing, a backfill ran at the same time as the scheduled run, and its `dbt build` failed with `Could not set lock on file`. So every task uses the 1-slot `desguace_lake` pool, created by `airflow-init`, with priority increasing along the chain: no two tasks ever run at once, and a run that has started finishes before another one begins.

| Situation | `python pipeline.py` | Airflow |
|---|---|---|
| Try the project, CI, change an assumption and see the effect | ✅ | |
| Scheduled monthly run, with download retries | | ✅ |
| Reprocess one month | ✅ `--periodo` (no history) | ✅ with history and range backfills |
| No Docker, or less than 4 GB of memory | ✅ | |

## Data model

```mermaid
erDiagram
    fct_piezas_recuperadas }o--|| dim_vehiculo : vehiculo_id
    fct_piezas_recuperadas }o--|| dim_autoparte : autoparte_id
    fct_piezas_recuperadas }o--|| dim_fecha : fecha_desmontaje
    fct_piezas_recuperadas {
        string codigo_pieza PK "degenerate dimension: one physical part"
        date fecha_baja_registral
        date fecha_ingreso
        date fecha_desmontaje
        date fecha_venta "null while on the shelf"
        decimal precio_venta_usd
        decimal costo_desmontaje_usd
        decimal margen_usd
        int dias_en_stock
    }
    dim_vehiculo {
        string vehiculo_id PK "dismantling certificate"
        string vin
        string vin_formato "iso | sin_wmi | legacy"
        string marca
        int anio_modelo
        int km_odometro
    }
    dim_autoparte {
        int autoparte_id PK "legal list item"
        string nombre
        string restriccion_legal
        string criticidad
    }
```

## Design decisions (the part worth reading)

1. **Grain: part type vs. physical part.** `dim_autoparte` holds the *type* of part (the legal list). Each physical unit is identified by its official code, which lives in the fact table as a degenerate dimension. Putting the unit ID in the dimension is a common mistake that inflates the dimension and breaks the grain.

2. **Accumulating snapshot.** A part moves through several milestones: deregistration, intake, dismantling and sale. One row per part, updated when it sells, makes time-to-sell and shelf age a simple column instead of a self-join.

3. **The VIN rule has to match reality.** "VIN = 17 characters" fails on old Argentine cars, which carry pre-ISO chassis numbers. The contract is conditional:
   - ISO 3779 (17 characters, no I/O/Q) applies only from a configurable model year.
   - The check digit (position 9) is a `warn`, not an `error`, because it is only mandatory in North America.
   - The manufacturer code (WMI) is cross-checked against the declared make. Makes missing from the WMI reference table are flagged `sin_wmi`: their VIN syntax is still validated, but the WMI check is skipped instead of failing on a made-up code.

4. **Cascading quarantine.** A bad record does not stop the whole batch: it is set aside with a reason. When a vehicle is rejected, its parts are rejected too, and so are those parts' sales. Without the cascade, the warehouse ended up with sales of parts that "don't exist", and the `relationships` tests caught it. That is how the rule was added.

5. **Volume alert against the same weekday.** A Saturday always looks like a drop next to a Tuesday. Each business day is compared with the average of the same weekday over the previous four weeks, so the weekly rhythm of the yard is not mistaken for a source failure. `--simulate-outage` shows the alert firing.

6. **The law as tests.**
   - Dismantling only after the deregistration certificate (`assert_desmontaje_despues_de_baja_registral`).
   - Every sale carries a part code (`not_null` + `relationships`).
   - Only parts from the legal list (quarantined at ingestion).
   - Each recoverable part carries its own code, even when sold together with another (e.g. engine + flywheel): `unique` + `not_null` on codigo_pieza.

7. **Data minimisation.** The DNRPA file includes the first owner's gender, birth year and country of birth. None of that answers a business question, so it is dropped at ingestion and never reaches the lake.

8. **USD, not ARS.** With high inflation, month-over-month comparisons in pesos are misleading, so all money is modelled in USD.

## Sample results (remote run, DNRPA Nov 2025–Oct 2026 · simulated operation: illustrative, not real figures)

| Insight | Value |
|---|---|
| Most profitable parts per dismantled unit | Engine (semi-assembled), 4x4 transfer case, turbocharger |
| Parts that lose money on average | 3 of 30 (cheap, slow movers: headliner, dashboard, water pump) |
| Recovery multiple, vehicles 20+ years old | **2.3×** the purchase price, against **0.8×** for vehicles under 10 years (so far) |
| Parts on the shelf for more than 60 days | ~79% of the current stock |

The engineering point is not these numbers, which come from my assumptions. It is that changing one assumption in `config/supuestos.yml` and re-running gives a new, fully tested answer in about 10 seconds.

## Project structure

```
desguace-analytics/
├── pipeline.py                  # orchestrator
├── config/supuestos.yml         # every business assumption, in one place
├── ingest/
│   ├── dnrpa.py                 # DNRPA download/read → Parquet
│   ├── simulate_desarmadero.py  # daily JSON events from real vehicles
│   ├── desarmadero.py           # JSON → Parquet, contracts, quarantine, volume alert
│   ├── contracts.py
│   └── make_sample_dnrpa.py     # offline sample with the official schema
├── data/sample/                 # versioned sample (everything else is rebuilt)
├── airflow/                     # optional: DAG, its tests, Dockerfile, docker-compose, .env.example
└── dbt_desguace/
    ├── seeds/                   # legal parts list, WMI codes
    ├── models/{staging,marts,kpis}
    ├── tests/                   # legal and temporal rules
    └── analyses/                # the 4 business questions
```

## Next steps

- Replace estimated prices with a real used-parts price feed (with freshness checks: a price older than 7 days is not used).
- Add the parts-price feed to the Airflow DAG as a second ingestion, with its own task and freshness check.
- Swap local Parquet for S3/GCS. The partition layout is already compatible.
- Historical series 2018–2026 (the DNRPA publishes every year).

---

**Author:** Matías Maher, Data Engineer with a background in vehicle type-approval (homologation) and auto-recycling operations · [Portfolio](https://matiasmaher78.github.io) · [GitHub](https://github.com/MatiasMaher78)
