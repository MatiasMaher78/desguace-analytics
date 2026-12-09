"""Ingesta de los partes diarios del desarmadero: JSON (landing) -> Parquet (raw).

Por cada día: aplana los tres tipos de evento, valida contratos, aparta lo malo
a cuarentena y controla el volumen contra el mismo día de semanas anteriores.
"""
from __future__ import annotations

import json
import shutil
from datetime import date

import pandas as pd

from common import DBT_DIR, LANDING, QUARANTINE, RAW, get_logger, load_config, log, write_partition
from contracts import quarantine, validate_desmontajes, validate_ingresos, validate_ventas, volume_check

logger = get_logger("ingest_desarmadero")

COLUMNAS = {
    "ingresos": ["certificado_baja", "vin", "marca", "modelo", "tipo", "anio_modelo", "origen",
                 "provincia_registro", "tramite_fecha", "km_odometro", "costo_compra_usd"],
    "desmontajes": ["codigo_pieza", "certificado_baja", "autoparte_id", "estado", "horas_desmontaje"],
    "ventas": ["codigo_pieza", "factura", "precio_usd"],
}


def run() -> dict:
    cfg = load_config()
    ids_recuperables = set(pd.read_csv(DBT_DIR / "seeds" / "autopartes_recuperables.csv")["autoparte_id"])
    carpetas = sorted((LANDING / "desarmadero").glob("dt=*"))
    if not carpetas:
        raise FileNotFoundError("No hay partes diarios en data/landing/desarmadero")

    # Reconstrucción completa de raw y cuarentena: misma entrada -> misma salida
    for ds in COLUMNAS:
        for root in (RAW, QUARANTINE):
            shutil.rmtree(root / f"desarmadero_{ds}", ignore_errors=True)

    historia: dict[date, int] = {}
    alertas, totales = [], {"validos": 0, "cuarentena": 0}
    motivos: dict[str, int] = {}
    # Cuarentena en cascada: vehículo rechazado -> sus piezas -> sus ventas
    certificados_rechazados: set[str] = set()
    codigos_rechazados: set[str] = set()

    for carpeta in carpetas:
        dt = carpeta.name.split("=")[1]
        dia = date.fromisoformat(dt)
        payload = json.loads((carpeta / "eventos.json").read_text(encoding="utf-8"))

        frames = {k: pd.DataFrame(payload.get(k, []), columns=COLUMNAS[k]) for k in COLUMNAS}
        frames["ingresos"]["fecha_ingreso"] = dt
        frames["desmontajes"]["fecha_desmontaje"] = dt
        frames["ventas"]["fecha_venta"] = dt

        validadores = {
            "ingresos": lambda d: validate_ingresos(d, cfg),
            "desmontajes": lambda d: validate_desmontajes(d, ids_recuperables, certificados_rechazados),
            "ventas": lambda d: validate_ventas(d, codigos_rechazados),
        }
        n_dia = 0
        for ds, df in frames.items():
            if df.empty:
                continue
            ok, bad = validadores[ds](df)
            if ds == "ingresos":
                certificados_rechazados.update(bad["certificado_baja"].dropna())
            if ds == "desmontajes":
                codigos_rechazados.update(bad["codigo_pieza"].dropna())
            if not ok.empty:
                write_partition(ok, f"desarmadero_{ds}", "dt", dt)
            totales["validos"] += len(ok)
            totales["cuarentena"] += quarantine(bad, f"desarmadero_{ds}", "dt", dt)
            for m in bad.get("motivo_cuarentena", []):
                motivos[m] = motivos.get(m, 0) + 1
            n_dia += len(df)

        if dia.weekday() < 5:  # el control de volumen aplica a días hábiles
            alerta = volume_check(historia, dia, n_dia,
                                  cfg["calidad"]["umbral_caida_volumen"], cfg["calidad"]["semanas_historia"])
            if alerta:
                alertas.append(alerta)
                log(logger, "ALERTA de volumen: el lote cayó contra el mismo día de semanas previas",
                    level=30, **alerta)
        historia[dia] = n_dia

    log(logger, "ingesta completa", dias=len(carpetas), **totales, motivos_cuarentena=motivos)
    return {"dias": len(carpetas), **totales, "motivos_cuarentena": motivos, "alertas_volumen": alertas}


if __name__ == "__main__":
    print(run())
