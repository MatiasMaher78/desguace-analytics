"""Tests del DAG: se importa sin errores, tareas, dependencias, reintentos y mapeo de período.

Corren en un entorno que tiene Airflow y NO tiene las dependencias del proyecto (job `dag` del CI):
así también se comprueba que el DAG no importa código del proyecto.
"""
from __future__ import annotations

import shlex
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow.sdk", reason="los tests del DAG necesitan Airflow (job `dag` del CI)")

import pendulum  # noqa: E402
from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parent.parent / "dags"
TZ = "America/Argentina/Buenos_Aires"
ORDEN = ["ingesta_dnrpa", "simulacion_desarmadero", "ingesta_desarmadero",
         "dbt_build", "resumen_kpis", "notificacion"]


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS))  # sin ejemplos: AIRFLOW__CORE__LOAD_EXAMPLES=False


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.dags.get("desguace_mensual")  # get_dag() consulta la base de metadatos


@pytest.fixture(scope="module")
def mod():
    import sys
    sys.path.insert(0, str(DAGS))
    import desguace_mensual
    return desguace_mensual


def corrida(logical_date=None, run_after=None, run_type="manual", conf=None):
    return SimpleNamespace(logical_date=logical_date, run_after=run_after, run_type=run_type, conf=conf or {})


# --- estructura ---------------------------------------------------------------------------------

def test_dag_importa_sin_errores(dagbag, dag):
    assert dagbag.import_errors == {}
    assert dag is not None


def test_tareas_y_cadena_lineal(dag):
    assert [t.task_id for t in dag.topological_sort()] == ORDEN
    for anterior, siguiente in zip(ORDEN, ORDEN[1:]):
        assert dag.get_task(anterior).downstream_task_ids == {siguiente}
    assert dag.get_task(ORDEN[0]).upstream_task_ids == set()
    assert dag.get_task(ORDEN[-1]).downstream_task_ids == set()


def test_un_solo_escritor(dag):
    assert dag.max_active_runs == 1
    assert dag.max_active_tasks == 1
    assert dag.catchup is False
    # el pool cubre también las corridas de backfill, que no cuentan para max_active_runs
    assert {t.pool for t in dag.tasks} == {"desguace_lake"}
    assert all(t.pool_slots == 1 for t in dag.tasks)


def test_prioridad_creciente_a_lo_largo_de_la_cadena(dag):
    pesos = [dag.get_task(t).priority_weight for t in ORDEN]
    assert pesos == sorted(pesos) and len(set(pesos)) == len(pesos)
    assert {str(dag.get_task(t).weight_rule) for t in ORDEN} <= {"absolute", "WeightRule.ABSOLUTE"}


def test_programacion_con_zona_horaria_explicita(dag):
    from airflow.sdk import CronTriggerTimetable
    assert isinstance(dag.timetable, CronTriggerTimetable)
    assert dag.timetable.expression == "0 6 15 * *"
    assert str(dag.timetable.timezone) == TZ


def test_reintentos(dag):
    ingesta = dag.get_task("ingesta_dnrpa")
    assert ingesta.retries == 4 and ingesta.retry_exponential_backoff
    assert ingesta.execution_timeout is not None
    assert dag.get_task("dbt_build").retries == 2
    for t in dag.tasks:
        assert t.execution_timeout is not None, t.task_id


def test_notificacion_corre_aunque_falle_un_paso(dag):
    notif = dag.get_task("notificacion")
    assert notif.trigger_rule == "all_done"
    assert notif.retries == 0  # reintentar un FALLO solo repetiría el aviso
    for t in ORDEN[:-1]:
        assert dag.get_task(t).trigger_rule == "all_success"


def test_comando_renderizado(dag, mod):
    """Cada tarea llama a pipeline.py con su paso y el contexto de la corrida (sin lógica propia)."""
    env = dag.get_template_env()
    ctx = {
        "run_id": "scheduled__2026-12-15T09:00:00+00:00",
        "params": {"periodo": "", "source": "remote", "simulate_outage": True, "fail_on_volume_alert": False},
        "dag_run": corrida(pendulum.datetime(2026, 12, 15, 6, tz=TZ), run_type="scheduled"),
        **dag.user_defined_macros,
    }
    for paso in ORDEN:
        argv = shlex.split(env.from_string(dag.get_task(paso).bash_command).render(**ctx))
        i = argv.index("pipeline.py")
        assert argv[i + 1:] == ["--step", paso, "--run-id", ctx["run_id"], "--source", "remote",
                                "--periodo", "2026-11", "--simulate-outage"]


# --- período ------------------------------------------------------------------------------------

@pytest.mark.parametrize("logical_date, esperado", [
    (pendulum.datetime(2026, 12, 15, 6, tz=TZ), "2026-11"),
    (pendulum.datetime(2026, 1, 15, 6, tz=TZ), "2025-12"),            # cruce de año
    (pendulum.datetime(2026, 3, 31, 6, tz=TZ), "2026-02"),            # fin de mes largo -> febrero
    (pendulum.datetime(2026, 1, 1, 1, tz="UTC"), "2025-11"),          # 31-dic 22:00 en Buenos Aires
])
def test_periodo_desde_logical_date(mod, logical_date, esperado):
    assert mod.periodo_objetivo(corrida(logical_date), {}) == esperado


def test_periodo_con_logical_date_none_usa_run_after(mod):
    dr = corrida(logical_date=None, run_after=pendulum.datetime(2026, 3, 2, 12, tz="UTC"))
    assert mod.periodo_objetivo(dr, {"periodo": ""}) == "2026-02"


def test_periodo_explicito_tiene_prioridad(mod):
    dr = corrida(pendulum.datetime(2026, 12, 15, 6, tz=TZ))
    assert mod.periodo_objetivo(dr, {"periodo": "2026-08"}) == "2026-08"


# --- relectura según el tipo de corrida ---------------------------------------------------------

def test_relectura_del_conf_manda(mod):
    assert mod.arg_relectura(corrida(run_type="scheduled", conf={"periodos_relectura": 0})) == "--relectura 0"
    assert mod.arg_relectura(corrida(run_type="backfill", conf={"periodos_relectura": 3})) == "--relectura 3"


def test_relectura_programada_usa_la_config_del_proyecto(mod):
    assert mod.arg_relectura(corrida(run_type="scheduled")) == ""


@pytest.mark.parametrize("run_type", ["manual", "backfill", "asset_triggered"])
def test_relectura_manual_y_backfill_es_cero(mod, run_type):
    assert mod.arg_relectura(corrida(run_type=run_type)) == "--relectura 0"
    assert mod.arg_relectura(corrida(run_type=run_type, conf={"periodos_relectura": None})) == "--relectura 0"
