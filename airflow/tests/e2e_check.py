"""Prueba de punta a punta del DAG sobre la muestra offline, sin levantar servicios.

Se corre con el Python del entorno de Airflow, después de `airflow db migrate`:

    DESGUACE_PYTHON=<python del venv del proyecto> python airflow/tests/e2e_check.py

1. `python pipeline.py` (línea de comando)             -> KPIs de referencia A
2. `airflow dags test` periodo 2026-10, dos veces        -> B y C; exige A == B == C
3. ídem con simulate_outage                              -> OK_CON_ALERTAS y alerta de volumen
4. ídem con simulate_outage + fail_on_volume_alert       -> FALLO, y notificacion igual corre
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RUNS = ROOT / "data" / "runs"
PROYECTO = os.environ["DESGUACE_PYTHON"]
# 2026-10 con relectura 2 escribe 08, 09 y 10: las mismas particiones que la línea de comando.
CONF = {"periodo": "2026-10", "periodos_relectura": 2, "source": "sample"}


def sh(cmd: list[str]) -> subprocess.CompletedProcess:
    print("$", " ".join(cmd), flush=True)
    res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if res.returncode != 0:
        print(res.stdout[-4000:], res.stderr[-4000:], sep="\n")
    return res


def resumen_cli() -> dict:
    assert sh([PROYECTO, "pipeline.py"]).returncode == 0, "pipeline.py falló"
    return json.loads(max(RUNS.glob("run_*.json"), key=lambda p: p.stat().st_mtime).read_text(encoding="utf-8"))


def resumen_dag(fecha: str, **conf) -> tuple[dict, subprocess.CompletedProcess]:
    previos = set(RUNS.glob("*/resumen.json"))
    res = sh(["airflow", "dags", "test", "desguace_mensual", fecha, "-c", json.dumps({**CONF, **conf})])
    # Cada corrida deja data/runs/<run_id saneado>/resumen.json (el run_id lo pone Airflow).
    nuevos = set(RUNS.glob("*/resumen.json")) - previos
    assert len(nuevos) == 1, f"se esperaba un resumen nuevo, hay {sorted(map(str, nuevos))}"
    resumen = json.loads(nuevos.pop().read_text(encoding="utf-8"))
    assert resumen.get("periodo") == CONF["periodo"], resumen.get("periodo")
    return resumen, res


def main() -> int:
    a = resumen_cli()
    b, rb = resumen_dag("2026-11-15")
    c, rc = resumen_dag("2026-11-16")
    assert rb.returncode == 0 and rc.returncode == 0, "airflow dags test falló"
    assert a["estado"] == b["estado"] == c["estado"] == "OK", (a["estado"], b["estado"], c["estado"])
    assert a["kpis"] == b["kpis"] == c["kpis"], "los KPIs del DAG no coinciden con los de la línea de comando"
    print("OK: KPIs idénticos (CLI y dos corridas del DAG para 2026-10)")

    d, _ = resumen_dag("2026-11-17", simulate_outage=True)
    assert d["estado"] == "OK_CON_ALERTAS", d["estado"]
    assert d["ingesta"]["alertas_volumen"], "simulate_outage no disparó la alerta de volumen"
    print("OK: simulate_outage dispara la alerta dentro del DAG")

    e, _ = resumen_dag("2026-11-18", simulate_outage=True, fail_on_volume_alert=True)
    assert e["estado"] == "FALLO" and "Alerta de volumen" in e["error"], e.get("error")
    print("OK: fail_on_volume_alert corta la corrida y notificacion igual informa")
    return 0


if __name__ == "__main__":
    sys.exit(main())
