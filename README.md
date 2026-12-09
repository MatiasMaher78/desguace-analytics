# desguace-analytics

[![ci](https://github.com/MatiasMaher78/desguace-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/MatiasMaher78/desguace-analytics/actions/workflows/ci.yml)

**TL;DR:** a vehicle dismantler makes money on a few parts and loses it on many. This project
takes official Argentine vehicle-deregistration data and tells the yard which parts are worth
dismantling, how much stock is sitting idle and which cars are worth buying, while automatically
checking that the dismantling law is followed.

**Key finding (real data):** from November 2025 to September 2026, **53.6%** of Argentina's car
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
```

The output is `data/warehouse.duckdb`. The four business queries are in `dbt_desguace/analyses/preguntas_de_negocio.sql`.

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
└── dbt_desguace/
    ├── seeds/                   # legal parts list, WMI codes
    ├── models/{staging,marts,kpis}
    ├── tests/                   # legal and temporal rules
    └── analyses/                # the 4 business questions
```

## Next steps

- Replace estimated prices with a real used-parts price feed (with freshness checks: a price older than 7 days is not used).
- Move `pipeline.py` to Prefect or Dagster once there is more than one source and a schedule.
- Swap local Parquet for S3/GCS. The partition layout is already compatible.
- Historical series 2018–2026 (the DNRPA publishes every year).

---

**Author:** Matías Maher, Data Engineer with a background in vehicle type-approval (homologation) and auto-recycling operations · [Portfolio](https://matiasmaher78.github.io) · [GitHub](https://github.com/MatiasMaher78)
