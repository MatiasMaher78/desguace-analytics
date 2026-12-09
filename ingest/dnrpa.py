"""Ingesta de bajas de automotores de la DNRPA (datos.jus.gob.ar) a Parquet particionado.

--source sample : CSVs de data/sample (esquema real, valores sintéticos), sin internet.
--source remote : descarga el ZIP anual vía API CKAN del portal de datos de Justicia.
"""
from __future__ import annotations

import io
import json
import shutil
import urllib.error
import urllib.request
import zipfile
from datetime import date

import pandas as pd

from common import QUARANTINE, RAW, SAMPLE, get_logger, load_config, log, write_partition
from contracts import quarantine, validate_dnrpa

logger = get_logger("ingest_dnrpa")

CKAN_API = "https://datos.jus.gob.ar/api/3/action/package_show?id=bajas-de-autos"
# SOLO RESPALDO: la fuente de verdad es la API CKAN, que lista los ZIP de cada año.
# Estas URLs se usan únicamente si la API no responde (publicadas en el portal, dic-2026).
FALLBACK_ZIPS = {
    2026: "https://datos.jus.gob.ar/dataset/13d8a178-1123-4eb3-8bee-694382475de2/resource/"
          "af56a6d6-bcb4-47fd-ae29-63bbfca6d88b/download/dnrpa-bajas-autos-2026.zip",
    2025: "https://datos.jus.gob.ar/dataset/13d8a178-1123-4eb3-8bee-694382475de2/resource/"
          "c402a9eb-c7d5-4297-b787-43cafa258db5/download/dnrpa-bajas-autos-2025.zip",
}
HEADERS = {"User-Agent": "desguace-analytics/1.0 (portfolio project)"}


def _get(url: str, timeout: int = 120) -> bytes:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


class ZipNoPublicado(RuntimeError):
    """El portal todavía no publicó el ZIP de ese año (típico en enero)."""


def _zip_url(year: int) -> str:
    try:
        meta = json.loads(_get(CKAN_API, timeout=30))
        for res in meta["result"]["resources"]:
            if res["url"].endswith(f"-{year}.zip"):
                return res["url"]
    except Exception as exc:  # la API puede estar caída: seguimos con el respaldo
        log(logger, "API CKAN no disponible, uso URL de respaldo", level=30, error=str(exc))
    if year in FALLBACK_ZIPS:
        return FALLBACK_ZIPS[year]
    raise ZipNoPublicado(f"No encontré el ZIP de bajas del año {year}")


def _read_zip(year: int) -> pd.DataFrame:
    url = _zip_url(year)
    log(logger, "descargando", url=url, anio=year)
    try:
        contenido = _get(url)
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            raise ZipNoPublicado(f"El ZIP de {year} no está publicado ({url})") from exc
        raise
    frames = []
    with zipfile.ZipFile(io.BytesIO(contenido)) as zf:
        for name in zf.namelist():
            if name.lower().endswith(".csv"):
                with zf.open(name) as f:
                    frames.append(pd.read_csv(f, dtype=str, encoding="utf-8"))
    if not frames:
        raise RuntimeError("El ZIP no contiene CSVs")
    return pd.concat(frames, ignore_index=True)


def read_remote(months: int, year: int | None = None) -> pd.DataFrame:
    """Descarga el ZIP del año; si la ventana de `months` meses cruza al año anterior, suma ese ZIP."""
    year = year or date.today().year
    try:
        df = _read_zip(year)
    except ZipNoPublicado as exc:
        log(logger, "ZIP del año no publicado todavía, uso el del año anterior", level=30,
            anio=year, detalle=str(exc))
        year -= 1
        df = _read_zip(year)
    meses = pd.to_datetime(df["tramite_fecha"], errors="coerce").dt.strftime("%Y-%m").nunique()
    if meses < months:
        log(logger, "la ventana cruza al año anterior: sumo su ZIP", meses_en_anio=meses,
            meses_pedidos=months, anio_anterior=year - 1)
        df = pd.concat([_read_zip(year - 1), df], ignore_index=True)
    return df


def read_sample() -> pd.DataFrame:
    files = sorted(SAMPLE.glob("dnrpa-bajas-autos-*.csv"))
    if not files:
        raise FileNotFoundError("No hay muestra. Corré: python ingest/make_sample_dnrpa.py")
    return pd.concat([pd.read_csv(f, dtype=str, encoding="utf-8") for f in files], ignore_index=True)


def run(source: str = "sample", months: int = 3, year: int | None = None) -> dict:
    df = read_sample() if source == "sample" else read_remote(months, year)
    log(logger, "leído", source=source, filas=len(df))

    valid, bad = validate_dnrpa(df)
    # La partición sale del dato (tramite_fecha), no del nombre del archivo.
    valid["periodo"] = pd.to_datetime(valid["tramite_fecha"]).dt.strftime("%Y-%m")
    periodos = sorted(valid["periodo"].unique())[-months:]

    # Limpieza de corridas anteriores: la cuarentena se reconstruye entera y en raw solo
    # quedan los períodos de esta ventana (si no, una corrida vieja contamina el warehouse).
    shutil.rmtree(QUARANTINE / "dnrpa_bajas", ignore_errors=True)
    raw_dir = RAW / "dnrpa_bajas"
    viejas = [d for d in raw_dir.glob("periodo=*") if d.name.split("=", 1)[1] not in periodos]
    for d in viejas:
        shutil.rmtree(d)
    if viejas:
        log(logger, "particiones fuera de la ventana borradas", particiones=[d.name for d in viejas])

    conteos = {}
    for p in periodos:
        part = valid[valid["periodo"] == p].drop(columns=["periodo"])
        write_partition(part, "dnrpa_bajas", "periodo", p)
        conteos[p] = len(part)
    q = quarantine(bad, "dnrpa_bajas", "periodo", "sin_periodo") if len(bad) else 0

    # Alerta de volumen mensual por tipo de trámite (y total): un mes incompleto puede
    # mantener el total y vaciar un subconjunto, p. ej. las bajas con recupero.
    umbral = load_config()["calidad"]["umbral_caida_volumen_mensual"]
    alertas = []
    if len(periodos) >= 3:
        en_ventana = valid[valid["periodo"].isin(periodos)]
        series = {"TOTAL": en_ventana.groupby("periodo").size()}
        for tipo, g in en_ventana.groupby("tramite_tipo"):
            series[tipo] = g.groupby("periodo").size()
        for tipo, s in series.items():
            s = s.reindex(periodos, fill_value=0)
            prom, ultimo = s.iloc[:-1].mean(), int(s.iloc[-1])
            if prom > 0 and ultimo < prom * (1 - umbral):
                alerta = {"periodo": periodos[-1], "tramite_tipo": tipo, "registros": ultimo,
                          "promedio": round(prom), "caida_pct": round(100 * (1 - ultimo / prom), 1)}
                log(logger, "ALERTA de volumen DNRPA", level=30, **alerta)
                alertas.append(alerta)

    log(logger, "particiones escritas", periodos=conteos, cuarentena=q)
    return {"periodos": conteos, "cuarentena": q, "alertas_volumen": alertas}


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["sample", "remote"], default="sample")
    ap.add_argument("--months", type=int, default=3)
    ap.add_argument("--year", type=int)
    a = ap.parse_args()
    print(run(a.source, a.months, a.year))
