"""desguace-analytics: corrida mensual con Airflow (opcional).

Cada tarea ejecuta `python pipeline.py --step <paso>` con el Python del entorno del proyecto
(`DESGUACE_PYTHON`). El DAG no importa código del proyecto ni repite su lógica: solo decide
qué período procesar, cuántos meses previos releer y con qué reintentos.

Período: el mes anterior a la fecha lógica (corrida del 15-dic -> 2026-11), o `periodo` en el conf.
Relectura: `periodos_relectura` del conf si viene; si no, la del YAML en corridas programadas
y 0 en manuales o backfill. Ver docs/airflow_plan.md.
"""
from __future__ import annotations

import os
import shlex
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, CronTriggerTimetable, Param

TZ = "America/Argentina/Buenos_Aires"
CRON = "0 6 15 * *"  # día 15, 06:00 hora de Buenos Aires

HOME = os.getenv("DESGUACE_HOME", str(Path(__file__).resolve().parents[2]))
PYTHON = os.getenv("DESGUACE_PYTHON", "python")

# Un solo escritor del lake (Parquet) y de warehouse.duckdb. max_active_runs=1 no alcanza: en
# Airflow 3 las corridas de backfill no cuentan para ese límite y corrían junto a las programadas.
# El pool (1 slot, lo crea airflow-init) serializa TODAS las tareas de este DAG, de cualquier corrida.
POOL = "desguace_lake"

# paso -> reintentos, espera, backoff exponencial, timeout. La descarga DNRPA es la que más falla.
PASOS = {
    "ingesta_dnrpa": dict(retries=4, retry_delay=timedelta(minutes=10), retry_exponential_backoff=True,
                          max_retry_delay=timedelta(hours=2), execution_timeout=timedelta(minutes=30)),
    "simulacion_desarmadero": dict(retries=1, retry_delay=timedelta(minutes=2),
                                   execution_timeout=timedelta(minutes=15)),
    "ingesta_desarmadero": dict(retries=1, retry_delay=timedelta(minutes=2),
                                execution_timeout=timedelta(minutes=15)),
    "dbt_build": dict(retries=2, retry_delay=timedelta(minutes=3), execution_timeout=timedelta(minutes=30)),
    "resumen_kpis": dict(retries=2, retry_delay=timedelta(minutes=1), execution_timeout=timedelta(minutes=5)),
    # Sin reintentos: sale con 1 cuando la corrida terminó en FALLO (para que el DAG quede en rojo),
    # y reintentar eso solo repetiría el aviso por webhook. El resumen se escribe antes del webhook.
    "notificacion": dict(retries=0, execution_timeout=timedelta(minutes=5), trigger_rule="all_done"),
}


def periodo_objetivo(dag_run, params) -> str:
    """AAAA-MM a procesar: `params.periodo` si viene; si no, el mes anterior a la fecha base.

    En Airflow 3 `logical_date` puede ser None (corridas manuales o por API): se usa `run_after`.
    """
    if params and params.get("periodo"):
        return params["periodo"]
    base = dag_run.logical_date or dag_run.run_after
    return pendulum.instance(base).in_timezone(TZ).subtract(months=1).strftime("%Y-%m")


def arg_relectura(dag_run) -> str:
    """Opción --relectura según el tipo de corrida.

    - `periodos_relectura` en el conf: ese valor.
    - corrida programada: sin opción, pipeline.py usa ingesta.periodos_relectura del YAML.
    - backfill o manual: 0, solo el período pedido.
    """
    valor = (dag_run.conf or {}).get("periodos_relectura")
    if valor is not None:
        return f"--relectura {int(valor)}"
    if dag_run.run_type == "scheduled":
        return ""
    return "--relectura 0"


def comando(paso: str) -> str:
    return (
        f"cd {shlex.quote(HOME)} && {shlex.quote(PYTHON)} pipeline.py --step {paso}"
        " --run-id '{{ run_id }}'"
        " --source {{ params.source }}"
        " --periodo {{ periodo_objetivo(dag_run, params) }}"
        " {{ arg_relectura(dag_run) }}"
        " {{ '--simulate-outage' if params.simulate_outage else '' }}"
        " {{ '--fail-on-volume-alert' if params.fail_on_volume_alert else '' }}"
    )


with DAG(
    dag_id="desguace_mensual",
    description="Bajas DNRPA -> desarmadero simulado -> dbt -> KPIs, un período por corrida",
    schedule=CronTriggerTimetable(CRON, timezone=TZ),
    start_date=pendulum.datetime(2026, 1, 1, tz=TZ),
    catchup=False,
    # DuckDB admite un solo proceso escritor: nunca dos corridas ni dos tareas a la vez.
    max_active_runs=1,
    max_active_tasks=1,
    user_defined_macros={"periodo_objetivo": periodo_objetivo, "arg_relectura": arg_relectura},
    params={
        "periodo": Param("", type="string", pattern=r"^(\d{4}-(0[1-9]|1[0-2]))?$",
                         description="AAAA-MM. Vacío: el mes anterior a la fecha lógica."),
        "source": Param(os.getenv("DESGUACE_SOURCE", "sample"), enum=["sample", "remote"],
                        description="sample: muestra offline del repo. remote: datos reales de la DNRPA."),
        "periodos_relectura": Param(None, type=["null", "integer"], minimum=0,
                                    description="Meses previos a releer. Vacío: 2 si es programada, 0 si no."),
        "simulate_outage": Param(False, type="boolean", description="Equivale a --simulate-outage."),
        "fail_on_volume_alert": Param(False, type="boolean", description="Equivale a --fail-on-volume-alert."),
    },
    tags=["desguace", "dnrpa", "dbt"],
    doc_md=__doc__,
) as dag:
    # Prioridad absoluta creciente a lo largo de la cadena: cuando se libera el slot del pool, una
    # corrida ya empezada le gana a la primera tarea de otra (menos intercalado entre corridas).
    tareas = [
        BashOperator(task_id=paso, bash_command=comando(paso), pool=POOL,
                     priority_weight=i, weight_rule="absolute", **cfg)
        for i, (paso, cfg) in enumerate(PASOS.items(), start=1)
    ]
    for anterior, siguiente in zip(tareas, tareas[1:]):
        anterior >> siguiente
