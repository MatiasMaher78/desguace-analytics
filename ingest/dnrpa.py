"""Ingesta de bajas de automotores de la DNRPA (datos.jus.gob.ar) a Parquet particionado.

--source sample : CSVs de data/sample (esquema real, valores sintéticos), sin internet.
--source remote : descarga el ZIP anual vía API CKAN del portal de datos de Justicia.
"""
from __future__ import annotations

import io
import json
import re
import shutil
import urllib.error
import urllib.request
import zipfile
from datetime import date

import pandas as pd

from common import QUARANTINE, RAW, SAMPLE, get_logger, load_config, log, write_partition
from contracts import DNRPA_COLUMNAS, quarantine, validate_dnrpa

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
    _marcar_fuente(raw_dir, source)  # la ventana entera quedó de esta fuente
    q = quarantine(bad, "dnrpa_bajas", "periodo", "sin_periodo") if len(bad) else 0

    umbral = load_config()["calidad"]["umbral_caida_volumen_mensual"]
    alertas = alertas_volumen_mensual(valid, periodos, umbral)

    log(logger, "particiones escritas", periodos=conteos, cuarentena=q)
    return {"periodos": conteos, "cuarentena": q, "alertas_volumen": alertas}


def alertas_volumen_mensual(df: pd.DataFrame, periodos: list[str], umbral: float) -> list[dict]:
    """Compara el ÚLTIMO período de `periodos` contra el promedio de los anteriores de la lista.

    Por tipo de trámite (y total): un mes incompleto puede mantener el total y vaciar un
    subconjunto, p. ej. las bajas con recupero. `df` necesita las columnas periodo y tramite_tipo.
    """
    alertas: list[dict] = []
    if len(periodos) < 3:
        return alertas
    en_ventana = df[df["periodo"].isin(periodos)]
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
    return alertas


# --- Modo por período (reproceso puntual / orquestador) ---------------------------------------

PERIODO_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


class PeriodoFueraDeVentana(ValueError):
    """El período pedido quedaría fuera de la ventana de ingesta.meses_dnrpa."""


class FuenteDistinta(ValueError):
    """El lake tiene particiones de otra fuente (sample vs remote): mezclarlas daría KPIs falsos."""


# Fuente de las particiones en disco. Empieza con "_": pyarrow y el glob de dbt la ignoran.
MARCA_FUENTE = "_fuente.txt"


def _marcar_fuente(raw_dir, source: str) -> None:
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / MARCA_FUENTE).write_text(source, encoding="utf-8")


def _verificar_fuente(raw_dir, source: str) -> None:
    """El modo por período no toca las demás particiones: todas tienen que ser de la misma fuente."""
    marca = raw_dir / MARCA_FUENTE
    if not _periodos_en_disco(raw_dir):
        return
    actual = marca.read_text(encoding="utf-8").strip() if marca.exists() else "desconocida"
    if actual != source:
        raise FuenteDistinta(
            f"Las particiones en {raw_dir} son de la fuente '{actual}' y se pidió '{source}'. "
            f"Reprocesar un solo período mezclaría fuentes. Reconstruí la ventana completa con "
            f"`python pipeline.py --source {source}` (sin --periodo) o usá otro DESGUACE_DATA_DIR.")


def sumar_meses(periodo: str, n: int) -> str:
    anio, mes = map(int, periodo.split("-"))
    total = anio * 12 + (mes - 1) + n
    return f"{total // 12:04d}-{total % 12 + 1:02d}"


def _periodos_en_disco(raw_dir) -> list[str]:
    return sorted(d.name.split("=", 1)[1] for d in raw_dir.glob("periodo=*"))


def read_remote_periodos(periodos: list[str]) -> pd.DataFrame:
    """Descarga los ZIP anuales que cubren `periodos`. Un año no publicado no corta la ingesta."""
    frames = []
    for anio in sorted({int(p[:4]) for p in periodos}):
        try:
            frames.append(_read_zip(anio))
        except ZipNoPublicado as exc:
            log(logger, "ZIP del año no publicado todavía", level=30, anio=anio, detalle=str(exc))
    if not frames:
        return pd.DataFrame(columns=DNRPA_COLUMNAS)
    return pd.concat(frames, ignore_index=True)


def run_periodo(source: str, months: int, periodo: str, relectura: int | None = None) -> dict:
    """Reescribe SOLO la partición `periodo` y, si relectura > 0, las de los meses anteriores.

    Ninguna otra partición se toca, salvo la poda de las que quedan fuera de la ventana de
    `months` meses (la misma regla del modo por defecto).
    """
    if not PERIODO_RE.match(periodo):
        raise ValueError(f"periodo inválido: {periodo!r} (se espera AAAA-MM)")
    cfg = load_config()
    if relectura is None:
        relectura = cfg["ingesta"]["periodos_relectura"]
    if relectura < 0:
        raise ValueError("relectura no puede ser negativa")

    raw_dir = RAW / "dnrpa_bajas"
    _verificar_fuente(raw_dir, source)
    en_disco = _periodos_en_disco(raw_dir)
    ancla = max(en_disco + [periodo])
    limite = sumar_meses(ancla, -(months - 1))
    if periodo < limite:
        raise PeriodoFueraDeVentana(
            f"El período {periodo} queda fuera de la ventana de {months} meses ({limite} a {ancla}). "
            "Para cargar historia, ampliá ingesta.meses_dnrpa en config/supuestos.yml.")
    objetivos = [p for p in (sumar_meses(periodo, -k) for k in range(relectura, -1, -1)) if p >= limite]

    df = read_sample() if source == "sample" else read_remote_periodos(objetivos)
    log(logger, "leído", source=source, filas=len(df), periodo=periodo, relectura=relectura)
    valid, bad = validate_dnrpa(df)
    valid["periodo"] = pd.to_datetime(valid["tramite_fecha"]).dt.strftime("%Y-%m")

    conteos_previos = {p: (len(pd.read_parquet(raw_dir / f"periodo={p}"))
                           if (raw_dir / f"periodo={p}").exists() else None) for p in objetivos}
    conteos, no_publicado = {}, False
    for p in objetivos:
        part = valid[valid["periodo"] == p].drop(columns=["periodo"])
        if part.empty:
            # Sin datos en la fuente: no se borra lo que haya en disco.
            if p == periodo:
                no_publicado = True
                log(logger, "período objetivo sin datos en la fuente (¿no publicado?)", level=30, periodo=p)
            else:
                log(logger, "período de relectura sin datos en la fuente", periodo=p)
            continue
        write_partition(part, "dnrpa_bajas", "periodo", p, root=RAW)
        conteos[p] = len(part)
    if conteos:
        _marcar_fuente(raw_dir, source)

    # Cuarentena de este reproceso: registros rechazados de los períodos tocados o sin fecha legible.
    fecha_bad = pd.to_datetime(bad["tramite_fecha"], errors="coerce").dt.strftime("%Y-%m")
    bad = bad[fecha_bad.isin(objetivos) | fecha_bad.isna()]
    shutil.rmtree(QUARANTINE / "dnrpa_bajas" / f"periodo={periodo}", ignore_errors=True)
    q = quarantine(bad, "dnrpa_bajas", "periodo", periodo) if len(bad) else 0

    # Poda de ventana, anclada en el período más nuevo que quedó en disco.
    en_disco = _periodos_en_disco(raw_dir)
    limite = sumar_meses(max(en_disco), -(months - 1)) if en_disco else limite
    viejas = [p for p in en_disco if p < limite]
    for p in viejas:
        shutil.rmtree(raw_dir / f"periodo={p}")
    if viejas:
        log(logger, "particiones fuera de la ventana borradas", particiones=viejas)

    # Alerta: el período objetivo contra los anteriores a él dentro de la ventana
    # (nunca contra períodos posteriores que ya estén en disco).
    alertas: list[dict] = []
    if periodo in conteos:
        serie = [p for p in _periodos_en_disco(raw_dir) if limite <= p <= periodo]
        df_serie = pd.concat(
            [pd.read_parquet(raw_dir / f"periodo={p}", columns=["tramite_tipo"]).assign(periodo=p)
             for p in serie], ignore_index=True)
        alertas = alertas_volumen_mensual(df_serie, serie, cfg["calidad"]["umbral_caida_volumen_mensual"])

    log(logger, "particiones escritas", periodos=conteos, previos=conteos_previos, cuarentena=q)
    return {"periodo_objetivo": periodo, "periodos": conteos, "conteos_previos": conteos_previos,
            "periodo_no_publicado": no_publicado, "cuarentena": q, "alertas_volumen": alertas}


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["sample", "remote"], default="sample")
    ap.add_argument("--months", type=int, default=3)
    ap.add_argument("--year", type=int)
    ap.add_argument("--periodo", help="AAAA-MM: reprocesa solo ese período")
    ap.add_argument("--relectura", type=int, help="meses anteriores a releer con --periodo")
    a = ap.parse_args()
    if a.periodo:
        print(run_periodo(a.source, a.months, a.periodo, a.relectura))
    else:
        print(run(a.source, a.months, a.year))
