"""Contratos de datos en la frontera de ingesta.

Regla de diseño: un registro malo NO tira abajo el lote. Va a cuarentena con el
motivo, el lote sigue, y el pipeline informa cuántos registros se apartaron.
"""
from __future__ import annotations

import re
from datetime import date, timedelta

import pandas as pd

from common import QUARANTINE, write_partition

# VIN ISO 3779: 17 caracteres, sin I, O ni Q (se confunden con 1 y 0)
VIN_ISO = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")
# Número de chasis anterior a la adopción del VIN ISO: alfanumérico libre
CHASIS_LEGACY = re.compile(r"^[A-Z0-9\-]{6,16}$")

TRAMITES_VALIDOS = {
    "AUTOMOTOR - BAJA C/RECUPERACION DE PIEZAS",
    "AUTOMOTOR - BAJA P/DEST/SIN/DESG/ENVEJ.",   # así, con punto final, lo publica la DNRPA
    "AUTOMOTOR - BAJA P/EXPORT. DEFINITIVA",
}

DNRPA_COLUMNAS = [
    "tramite_tipo", "tramite_fecha", "fecha_inscripcion_inicial",
    "registro_seccional_codigo", "registro_seccional_descripcion", "registro_seccional_provincia",
    "automotor_origen", "automotor_anio_modelo", "automotor_tipo_codigo", "automotor_tipo_descripcion",
    "automotor_marca_codigo", "automotor_marca_descripcion", "automotor_modelo_codigo",
    "automotor_modelo_descripcion", "automotor_uso_codigo", "automotor_uso_descripcion",
    "titular_tipo_persona",
]

# Minimización de datos: lo que no hace falta para el análisis no entra al lake.
DNRPA_COLUMNAS_PERSONALES = [
    "titular_domicilio_localidad", "titular_genero", "titular_anio_nacimiento",
    "titular_pais_nacimiento", "titular_pais_nacimiento_id", "titular_porcentaje_titularidad",
    "titular_domicilio_provincia", "titular_domicilio_provincia_id",
]


class ContractError(Exception):
    """Falla estructural (faltan columnas): no tiene sentido seguir."""


def _split(df: pd.DataFrame, reasons: pd.Series) -> tuple[pd.DataFrame, pd.DataFrame]:
    bad_mask = reasons.notna()
    bad = df[bad_mask].copy()
    bad["motivo_cuarentena"] = reasons[bad_mask]
    return df[~bad_mask].copy(), bad


def _first_reason(checks: list[tuple[pd.Series, str]], index) -> pd.Series:
    reasons = pd.Series([None] * len(index), index=index, dtype="object")
    for mask, text in checks:
        reasons = reasons.where(~(mask & reasons.isna()), text)
    return reasons


def validate_dnrpa(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    faltantes = set(DNRPA_COLUMNAS) - set(df.columns)
    if faltantes:
        raise ContractError(f"La fuente DNRPA cambió de esquema; faltan columnas: {sorted(faltantes)}")

    df = df.drop(columns=[c for c in DNRPA_COLUMNAS_PERSONALES if c in df.columns])
    fecha = pd.to_datetime(df["tramite_fecha"], errors="coerce")
    anio = pd.to_numeric(df["automotor_anio_modelo"], errors="coerce")
    checks = [
        (~df["tramite_tipo"].isin(TRAMITES_VALIDOS), "tramite_tipo desconocido"),
        (fecha.isna(), "tramite_fecha inválida"),
        (anio.isna() | (anio < 1900) | (anio > date.today().year + 1), "anio_modelo fuera de rango"),
        (df["automotor_marca_descripcion"].isna(), "marca nula"),
    ]
    return _split(df, _first_reason(checks, df.index))


def validate_ingresos(df: pd.DataFrame, cfg: dict) -> tuple[pd.DataFrame, pd.DataFrame]:
    iso = df["anio_modelo"] >= cfg["vehiculo"]["anio_vin_iso"]
    vin = df["vin"].fillna("")
    checks = [
        (df["certificado_baja"].isna(), "sin Certificado de Baja y Desarme"),
        (iso & ~vin.str.match(VIN_ISO), "VIN no cumple ISO 3779 (17 car., sin I/O/Q)"),
        (~iso & ~vin.str.match(CHASIS_LEGACY), "número de chasis legacy inválido"),
        (pd.to_datetime(df["fecha_ingreso"]) < pd.to_datetime(df["tramite_fecha"]),
         "ingresó antes de la baja registral"),
        (df["costo_compra_usd"] < 0, "costo de compra negativo"),
    ]
    return _split(df, _first_reason(checks, df.index))


def validate_desmontajes(df: pd.DataFrame, ids_recuperables: set[int],
                         certificados_rechazados: set[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    checks = [
        (df["codigo_pieza"].isna(), "pieza sin código identificatorio"),
        (df["certificado_baja"].isin(certificados_rechazados), "pieza de un vehículo rechazado en el ingreso"),
        (~df["autoparte_id"].isin(ids_recuperables), "autoparte fuera del listado del Decreto 536/2025"),
        (~df["estado"].isin(["A", "B", "C"]), "estado de pieza inválido"),
    ]
    return _split(df, _first_reason(checks, df.index))


def validate_ventas(df: pd.DataFrame, codigos_rechazados: set[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    checks = [
        (df["codigo_pieza"].isna(), "venta sin código identificatorio (la factura debe incluirlo)"),
        # Cuarentena en cascada: si la pieza fue rechazada al desmontarse, su venta tampoco entra
        (df["codigo_pieza"].isin(codigos_rechazados), "venta de una pieza rechazada en el desmontaje"),
        (df["precio_usd"].isna() | (df["precio_usd"] < 0), "precio de venta inválido"),
    ]
    return _split(df, _first_reason(checks, df.index))


def quarantine(bad: pd.DataFrame, dataset: str, partition_key: str, partition_value: str) -> int:
    if bad.empty:
        return 0
    write_partition(bad, dataset, partition_key, partition_value, root=QUARANTINE)
    return len(bad)


def volume_check(history: dict[date, int], day: date, count: int, threshold: float, weeks: int) -> dict | None:
    """Compara el lote del día contra el promedio del MISMO día de la semana.

    Un sábado siempre tiene menos actividad que un martes: comparar contra el
    promedio general dispararía falsas alarmas todas las semanas.
    """
    previos = [history[day - timedelta(weeks=w)] for w in range(1, weeks + 1)
               if (day - timedelta(weeks=w)) in history]
    if len(previos) < 2:
        return None  # sin historia suficiente no se alerta
    promedio = sum(previos) / len(previos)
    if promedio > 0 and count < promedio * (1 - threshold):
        return {"fecha": day.isoformat(), "registros": count,
                "promedio_mismo_dia": round(promedio, 1),
                "caida_pct": round(100 * (1 - count / promedio), 1)}
    return None
