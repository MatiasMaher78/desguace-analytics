"""Orquestador del pipeline: un solo comando, pasos encadenados, logs estructurados.

    python pipeline.py                      # muestra local, sin internet
    python pipeline.py --source remote      # datos reales de la DNRPA
    python pipeline.py --simulate-outage    # demuestra la alerta de volumen
    python pipeline.py --periodo 2026-09    # reprocesa solo ese período DNRPA (idempotente)
    python pipeline.py --step dbt_build --run-id r1   # un paso suelto (lo usa el DAG de Airflow)

Pasos: ingesta DNRPA -> simulación del desarmadero -> ingesta + contratos + cuarentena
       -> dbt build (modelos + tests) -> resumen de KPIs -> notificación.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "ingest"))

from common import DATA, DBT_DIR, get_logger, load_config, log  # noqa: E402
import desarmadero  # noqa: E402
import dnrpa  # noqa: E402
import simulate_desarmadero  # noqa: E402

logger = get_logger("pipeline")


def step(name: str, fn, *args, **kwargs):
    t0 = time.perf_counter()
    log(logger, "inicio", paso=name)
    try:
        result = fn(*args, **kwargs)
    except Exception as exc:
        log(logger, "falló", level=40, paso=name, error=f"{type(exc).__name__}: {exc}")
        raise
    log(logger, "ok", paso=name, segundos=round(time.perf_counter() - t0, 2))
    return result


def run_dbt(args: list[str]) -> dict:
    from dbt.cli.main import dbtRunner

    cfg = load_config()
    dbt_vars = {
        "costo_hora_taller_usd": cfg["costos"]["costo_hora_taller_usd"],
        "anio_vin_iso": cfg["vehiculo"]["anio_vin_iso"],
        # un solo umbral para la alerta de ingesta y el flag del KPI de mercado
        "umbral_periodo_incompleto": cfg["calidad"]["umbral_caida_volumen_mensual"],
    }
    os.environ.setdefault("DESGUACE_DATA_DIR", DATA.as_posix())
    full = args + ["--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
                   "--vars", json.dumps(dbt_vars)]
    res = dbtRunner().invoke(full)
    resumen = {"success": res.success, "pass": 0, "warn": 0, "error": 0, "skip": 0}
    if res.result is not None and hasattr(res.result, "results"):
        for r in res.result.results:
            status = str(r.status).lower()
            if status in ("pass", "success"):
                resumen["pass"] += 1
            elif status == "warn":
                resumen["warn"] += 1
            elif status in ("error", "fail", "runtime error"):
                resumen["error"] += 1
            elif status == "skipped":
                resumen["skip"] += 1
    if not res.success:
        raise RuntimeError(f"dbt {args[0]} falló: {resumen}")
    return resumen


def kpi_summary() -> dict:
    import duckdb

    # misma configuración que la conexión que dbt dejó abierta en este proceso
    con = duckdb.connect(str(DATA / "warehouse.duckdb"))
    try:
        q = lambda sql: con.execute(sql).fetchone()  # noqa: E731
        # El KPI principal excluye los períodos que parecen incompletos; se informan aparte.
        excluidos = [r[0] for r in con.execute(
            """select distinct periodo from kpis.kpi_mercado_bajas
               where periodo_posiblemente_incompleto order by 1""").fetchall()]
        mercado = q("""select round(100.0 * sum(bajas_con_recuperacion) / sum(bajas_total), 1),
                              coalesce(sum(bajas_total), 0) from kpis.kpi_mercado_bajas
                       where not periodo_posiblemente_incompleto""")
        stock = q("""select count(*) filter (where estado_stock = 'en_stock'),
                            count(*) filter (where dias_en_stock > 60),
                            round(100.0 * count(*) filter (where estado_stock = 'vendida') / count(*), 1)
                     from marts.fct_piezas_recuperadas""")
        veh = q("""select count(*), round(avg(multiplo_recupero), 2)
                   from kpis.kpi_recupero_por_vehiculo""")
        top = con.execute("""select nombre, margen_esperado_por_pieza_usd from kpis.kpi_rotacion_autopartes
                         order by margen_esperado_por_pieza_usd desc limit 3""").fetchall()
        no_conviene = q("""select count(*) from kpis.kpi_rotacion_autopartes
                           where recomendacion like 'no conviene%'""")[0]
    finally:
        con.close()
    return {
        "mercado_pct_bajas_con_recupero": mercado[0], "mercado_bajas_total": int(mercado[1]),
        "mercado_periodos_excluidos": excluidos,
        "vehiculos_procesados": veh[0], "multiplo_recupero_medio": veh[1],
        "piezas_en_stock": stock[0], "piezas_mas_60_dias": stock[1], "tasa_venta_pct": stock[2],
        "top3_margen_esperado": [{"autoparte": n, "usd": m} for n, m in top],
        "autopartes_que_no_conviene_desmontar": no_conviene,
    }


def notify(summary: dict, out: Path | None = None) -> None:
    runs = DATA / "runs"
    runs.mkdir(parents=True, exist_ok=True)
    out = out or runs / f"run_{datetime.now():%Y%m%d_%H%M%S}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    # relativo al repo si se puede; con DESGUACE_DATA_DIR fuera del repo, la ruta absoluta
    archivo = out.relative_to(ROOT) if out.is_relative_to(ROOT) else out
    log(logger, "resumen guardado", archivo=str(archivo))
    webhook = os.getenv("DESGUACE_WEBHOOK_URL")  # Slack/Discord/n8n: opcional
    if webhook:
        text = f"desguace-analytics: {summary['estado']} | {json.dumps(summary.get('kpis', {}), ensure_ascii=False)}"
        req = urllib.request.Request(webhook, data=json.dumps({"text": text}).encode(),
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=10)


# --- Pasos: la misma tabla la usan la corrida completa y --step (orquestadores) ---------------

def _alertas(summary: dict) -> list:
    return (summary.get("ingesta", {}).get("alertas_volumen", [])
            + summary.get("dnrpa", {}).get("alertas_volumen", []))


def paso_ingesta_dnrpa(a, summary: dict) -> None:
    if a.periodo:
        summary["dnrpa"] = step("ingesta_dnrpa", dnrpa.run_periodo, a.source, a.months, a.periodo, a.relectura)
    else:
        summary["dnrpa"] = step("ingesta_dnrpa", dnrpa.run, a.source, a.months)


def paso_simulacion(a, summary: dict) -> None:
    summary["simulacion"] = step("simulacion_desarmadero", simulate_desarmadero.run,
                                 outage_last_day=a.simulate_outage)


def paso_ingesta_desarmadero(a, summary: dict) -> None:
    summary["ingesta"] = step("ingesta_desarmadero", desarmadero.run)
    alertas = _alertas(summary)
    if alertas and a.fail_on_volume_alert:
        raise RuntimeError(f"Alerta de volumen: {alertas}")


def paso_dbt_build(a, summary: dict) -> None:
    summary["dbt"] = step("dbt_build", run_dbt, ["build"])
    if a.source == "remote":  # con la muestra, la frescura no tiene sentido
        try:
            step("dbt_source_freshness", run_dbt, ["source", "freshness"])
        except RuntimeError as exc:
            log(logger, "fuente DNRPA desactualizada", level=30, detalle=str(exc))


def paso_resumen_kpis(a, summary: dict) -> None:
    summary["kpis"] = step("resumen_kpis", kpi_summary)


# nombre del paso -> (función, clave del resultado en el resumen)
PASOS = {
    "ingesta_dnrpa": (paso_ingesta_dnrpa, "dnrpa"),
    "simulacion_desarmadero": (paso_simulacion, "simulacion"),
    "ingesta_desarmadero": (paso_ingesta_desarmadero, "ingesta"),
    "dbt_build": (paso_dbt_build, "dbt"),
    "resumen_kpis": (paso_resumen_kpis, "kpis"),
}
NOTIFICACION = "notificacion"


def estado_final(summary: dict) -> str:
    """OK / OK_CON_ALERTAS para una corrida que llegó al final sin excepciones."""
    con_alertas = (_alertas(summary) or summary.get("dbt", {}).get("warn")
                   or summary.get("dnrpa", {}).get("periodo_no_publicado"))
    return "OK_CON_ALERTAS" if con_alertas else "OK"


def run_id_seguro(run_id: str) -> str:
    """Los run_id de Airflow traen ':' y '+', que no son válidos como nombre de carpeta en NTFS."""
    limpio = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id).strip("._")
    if not limpio:
        raise ValueError(f"run_id inválido: {run_id!r}")
    return limpio


def agregar_pasos(estados: dict[str, dict | None]) -> dict:
    """Arma el resumen de una corrida por pasos a partir del estado que dejó cada paso.

    `estados` va de nombre de paso -> contenido de su archivo (None si el paso no corrió).
    """
    summary: dict = {}
    error = None
    for nombre, (_, clave) in PASOS.items():
        est = estados.get(nombre)
        if est is None:
            error = error or f"el paso {nombre} no corrió"
            continue
        summary.setdefault("inicio", est.get("inicio"))
        summary.setdefault("source", est.get("source"))
        if est.get("periodo"):
            summary.setdefault("periodo", est["periodo"])
        if est.get("ok"):
            summary[clave] = est["resultado"]
        else:
            error = error or f"{nombre}: {est.get('error')}"
    if error:
        summary["estado"], summary["error"] = "FALLO", error
    else:
        summary["estado"] = estado_final(summary)
    return summary


def _leer_estado(path: Path) -> dict | None:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def run_step(a) -> int:
    """Corre un solo paso. El estado entre pasos (procesos distintos) va a data/runs/<run_id>/."""
    run_dir = DATA / "runs" / run_id_seguro(a.run_id)
    run_dir.mkdir(parents=True, exist_ok=True)
    estados = {n: _leer_estado(run_dir / f"{n}.json") for n in PASOS}

    if a.step == NOTIFICACION:
        summary = agregar_pasos(estados)
        summary["fin"] = datetime.now().isoformat(timespec="seconds")
        notify(summary, out=run_dir / "resumen.json")
        log(logger, "pipeline terminado", estado=summary["estado"], kpis=summary.get("kpis"))
        return 1 if summary["estado"] == "FALLO" else 0

    # resultados de los pasos previos que ya corrieron bien (p. ej. alertas de la ingesta DNRPA)
    summary = {clave: estados[n]["resultado"] for n, (_, clave) in PASOS.items()
               if estados.get(n) and estados[n].get("ok")}
    fn, clave = PASOS[a.step]
    estado = {"paso": a.step, "inicio": datetime.now().isoformat(timespec="seconds"),
              "source": a.source, "periodo": a.periodo}
    try:
        fn(a, summary)
        estado.update(ok=True, resultado=summary[clave])
        code = 0
    except Exception as exc:
        estado.update(ok=False, error=f"{type(exc).__name__}: {exc}")
        log(logger, "pipeline cortado", level=40, paso=a.step, motivo=estado["error"])
        code = 1
    estado["fin"] = datetime.now().isoformat(timespec="seconds")
    (run_dir / f"{a.step}.json").write_text(
        json.dumps(estado, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return code


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    cfg = load_config()
    ap = argparse.ArgumentParser(description="Pipeline desguace-analytics")
    ap.add_argument("--source", choices=["sample", "remote"], default="sample")
    ap.add_argument("--months", type=int, default=cfg["ingesta"]["meses_dnrpa"],
                    help="meses de bajas DNRPA a procesar (default: ingesta.meses_dnrpa en supuestos.yml)")
    ap.add_argument("--simulate-outage", action="store_true", help="recorta el último lote para disparar la alerta")
    ap.add_argument("--fail-on-volume-alert", action="store_true", help="cortar el pipeline ante una alerta de volumen")
    ap.add_argument("--periodo", help="AAAA-MM: reprocesar solo ese período DNRPA (idempotente)")
    ap.add_argument("--relectura", type=int,
                    help="con --periodo: meses anteriores a releer (default: ingesta.periodos_relectura)")
    ap.add_argument("--step", choices=[*PASOS, NOTIFICACION],
                    help="correr un solo paso (para orquestadores); requiere --run-id")
    ap.add_argument("--run-id", help="identificador de la corrida; el estado entre pasos va a data/runs/<run_id>/")
    a = ap.parse_args(argv)
    if a.periodo and not dnrpa.PERIODO_RE.match(a.periodo):
        ap.error(f"--periodo debe ser AAAA-MM (recibido: {a.periodo})")
    if a.relectura is not None and not a.periodo:
        ap.error("--relectura solo tiene sentido con --periodo")
    if a.relectura is not None and a.relectura < 0:
        ap.error("--relectura no puede ser negativa")
    if a.step and not a.run_id:
        ap.error("--step requiere --run-id")
    return a


def main() -> int:
    a = parse_args()
    if a.step:
        return run_step(a)

    summary: dict = {"inicio": datetime.now().isoformat(timespec="seconds"), "source": a.source}
    if a.periodo:
        summary["periodo"] = a.periodo
    try:
        for fn, _ in PASOS.values():
            fn(a, summary)
        summary["estado"] = estado_final(summary)
        code = 0
    except Exception as exc:
        summary["estado"] = "FALLO"
        summary["error"] = f"{type(exc).__name__}: {exc}"
        log(logger, "pipeline cortado", level=40, motivo=summary["error"])
        code = 1
    summary["fin"] = datetime.now().isoformat(timespec="seconds")
    notify(summary)
    log(logger, "pipeline terminado", estado=summary["estado"], kpis=summary.get("kpis"))
    return code


if __name__ == "__main__":
    sys.exit(main())
