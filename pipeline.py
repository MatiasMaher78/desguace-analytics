"""Orquestador del pipeline: un solo comando, pasos encadenados, logs estructurados.

    python pipeline.py                      # muestra local, sin internet
    python pipeline.py --source remote      # datos reales de la DNRPA
    python pipeline.py --simulate-outage    # demuestra la alerta de volumen

Pasos: ingesta DNRPA -> simulación del desarmadero -> ingesta + contratos + cuarentena
       -> dbt build (modelos + tests) -> resumen de KPIs -> notificación.
"""
from __future__ import annotations

import argparse
import json
import os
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


def notify(summary: dict) -> None:
    runs = DATA / "runs"
    runs.mkdir(parents=True, exist_ok=True)
    out = runs / f"run_{datetime.now():%Y%m%d_%H%M%S}.json"
    out.write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    log(logger, "resumen guardado", archivo=str(out.relative_to(ROOT)))
    webhook = os.getenv("DESGUACE_WEBHOOK_URL")  # Slack/Discord/n8n: opcional
    if webhook:
        text = f"desguace-analytics: {summary['estado']} | {json.dumps(summary.get('kpis', {}), ensure_ascii=False)}"
        req = urllib.request.Request(webhook, data=json.dumps({"text": text}).encode(),
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=10)


def main() -> int:
    ap = argparse.ArgumentParser(description="Pipeline desguace-analytics")
    ap.add_argument("--source", choices=["sample", "remote"], default="sample")
    ap.add_argument("--months", type=int, default=load_config()["ingesta"]["meses_dnrpa"],
                    help="meses de bajas DNRPA a procesar (default: ingesta.meses_dnrpa en supuestos.yml)")
    ap.add_argument("--simulate-outage", action="store_true", help="recorta el último lote para disparar la alerta")
    ap.add_argument("--fail-on-volume-alert", action="store_true", help="cortar el pipeline ante una alerta de volumen")
    a = ap.parse_args()

    summary: dict = {"inicio": datetime.now().isoformat(timespec="seconds"), "source": a.source}
    try:
        summary["dnrpa"] = step("ingesta_dnrpa", dnrpa.run, a.source, a.months)
        summary["simulacion"] = step("simulacion_desarmadero", simulate_desarmadero.run,
                                     outage_last_day=a.simulate_outage)
        summary["ingesta"] = step("ingesta_desarmadero", desarmadero.run)

        alertas = summary["ingesta"]["alertas_volumen"] + summary["dnrpa"]["alertas_volumen"]
        if alertas and a.fail_on_volume_alert:
            raise RuntimeError(f"Alerta de volumen: {alertas}")

        summary["dbt"] = step("dbt_build", run_dbt, ["build"])
        if a.source == "remote":  # con la muestra, la frescura no tiene sentido
            try:
                step("dbt_source_freshness", run_dbt, ["source", "freshness"])
            except RuntimeError as exc:
                log(logger, "fuente DNRPA desactualizada", level=30, detalle=str(exc))
        summary["kpis"] = step("resumen_kpis", kpi_summary)
        summary["estado"] = "OK_CON_ALERTAS" if alertas or summary["dbt"]["warn"] else "OK"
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
