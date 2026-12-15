"""Corrida por pasos (--step): agregación del estado, saneo del run_id y validación de opciones."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import pipeline  # noqa: E402

OK = {"ok": True, "inicio": "2026-12-15T06:00:00", "source": "sample", "periodo": "2026-11"}
RESULTADOS = {
    "ingesta_dnrpa": {"periodos": {"2026-11": 10}, "alertas_volumen": [], "periodo_no_publicado": False},
    "simulacion_desarmadero": {"dias": 1},
    "ingesta_desarmadero": {"dias": 1, "alertas_volumen": []},
    "dbt_build": {"success": True, "pass": 40, "warn": 0, "error": 0, "skip": 0},
    "resumen_kpis": {"mercado_bajas_total": 10},
}


def estados(**cambios):
    base = {n: {**OK, "resultado": r} for n, r in RESULTADOS.items()}
    base.update(cambios)
    return base


def test_todos_los_pasos_ok():
    s = pipeline.agregar_pasos(estados())
    assert s["estado"] == "OK"
    assert s["kpis"] == {"mercado_bajas_total": 10}
    assert s["periodo"] == "2026-11" and s["source"] == "sample"


def test_alerta_de_volumen_da_ok_con_alertas():
    alerta = {"fecha": "2026-11-30", "registros": 12}
    s = pipeline.agregar_pasos(estados(ingesta_desarmadero={
        **OK, "resultado": {"dias": 1, "alertas_volumen": [alerta]}}))
    assert s["estado"] == "OK_CON_ALERTAS"


def test_periodo_no_publicado_da_ok_con_alertas():
    s = pipeline.agregar_pasos(estados(ingesta_dnrpa={
        **OK, "resultado": {**RESULTADOS["ingesta_dnrpa"], "periodo_no_publicado": True}}))
    assert s["estado"] == "OK_CON_ALERTAS"


def test_paso_fallido_da_fallo_con_su_error():
    s = pipeline.agregar_pasos(estados(dbt_build={**OK, "ok": False, "error": "RuntimeError: boom"}))
    assert s["estado"] == "FALLO"
    assert s["error"] == "dbt_build: RuntimeError: boom"


def test_paso_que_no_corrio_da_fallo():
    e = estados()
    e["resumen_kpis"] = None
    s = pipeline.agregar_pasos(e)
    assert s["estado"] == "FALLO" and "resumen_kpis" in s["error"]


def test_primer_error_es_el_que_se_informa():
    e = estados(simulacion_desarmadero={**OK, "ok": False, "error": "X"})
    for n in ("ingesta_desarmadero", "dbt_build", "resumen_kpis"):
        e[n] = None  # upstream_failed en Airflow: no corrieron
    assert pipeline.agregar_pasos(e)["error"] == "simulacion_desarmadero: X"


@pytest.mark.parametrize("run_id, esperado", [
    ("manual__2026-12-15T06:00:00+00:00", "manual__2026-12-15T06_00_00_00_00"),
    ("scheduled__2026-12-15T09:00:00+00:00", "scheduled__2026-12-15T09_00_00_00_00"),
    ("r1", "r1"),
    ("../../etc", "etc"),
])
def test_run_id_seguro(run_id, esperado):
    assert pipeline.run_id_seguro(run_id) == esperado


def test_run_id_vacio_falla():
    with pytest.raises(ValueError):
        pipeline.run_id_seguro("::")


@pytest.mark.parametrize("argv", [
    ["--step", "dbt_build"],                   # falta --run-id
    ["--periodo", "2026-13"],
    ["--periodo", "202611"],
    ["--relectura", "1"],                      # sin --periodo
    ["--periodo", "2026-11", "--relectura", "-1"],
])
def test_opciones_invalidas(argv):
    with pytest.raises(SystemExit):
        pipeline.parse_args(argv)


def test_sin_opciones_nuevas_queda_como_hoy():
    a = pipeline.parse_args([])
    assert (a.step, a.run_id, a.periodo, a.relectura) == (None, None, None, None)
    assert a.source == "sample"
