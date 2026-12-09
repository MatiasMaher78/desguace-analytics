"""Tests de los contratos de ingesta: rápidos, sin red y sin tocar data/."""
from datetime import date, timedelta

import pandas as pd
import pytest

from common import limpiar_marca
from contracts import validate_desmontajes, validate_ingresos, validate_ventas, volume_check

CFG = {"vehiculo": {"anio_vin_iso": 1990}}
VIN_OK = "8AWZZZ377YA000001"          # 17 caracteres, sin I/O/Q
LUNES = date(2026, 11, 30)


def _ingreso(cert: str, vin: str, anio: int) -> dict:
    return {"certificado_baja": cert, "vin": vin, "anio_modelo": anio,
            "tramite_fecha": "2026-11-01", "fecha_ingreso": "2026-11-02", "costo_compra_usd": 500.0}


# --- volume_check -----------------------------------------------------------------------------

def _historia(valor: int, semanas: int = 4) -> dict:
    return {LUNES - timedelta(weeks=w): valor for w in range(1, semanas + 1)}


def test_volume_check_dispara_ante_caida_contra_mismo_dia():
    alerta = volume_check(_historia(100), LUNES, 40, threshold=0.5, weeks=4)
    assert alerta == {"fecha": "2026-11-30", "registros": 40, "promedio_mismo_dia": 100.0, "caida_pct": 60.0}


def test_volume_check_no_dispara_dentro_del_umbral():
    assert volume_check(_historia(100), LUNES, 60, threshold=0.5, weeks=4) is None


def test_volume_check_no_dispara_sin_historia_suficiente():
    assert volume_check(_historia(100, semanas=1), LUNES, 1, threshold=0.5, weeks=4) is None


def test_volume_check_ignora_otros_dias_de_la_semana():
    # un domingo flojo el día anterior no cuenta como historia del lunes
    historia = {**_historia(100), LUNES - timedelta(days=1): 5}
    assert volume_check(historia, LUNES, 80, threshold=0.5, weeks=4) is None


# --- validate_ingresos ------------------------------------------------------------------------

def test_vin_con_letra_o_va_a_cuarentena():
    vin_malo = VIN_OK[:5] + "O" + VIN_OK[6:]
    ok, bad = validate_ingresos(pd.DataFrame([_ingreso("CBD-1", VIN_OK, 2010),
                                              _ingreso("CBD-2", vin_malo, 2010)]), CFG)
    assert ok["certificado_baja"].tolist() == ["CBD-1"]
    assert bad["certificado_baja"].tolist() == ["CBD-2"]
    assert bad["motivo_cuarentena"].iloc[0].startswith("VIN no cumple ISO 3779")


def test_chasis_legacy_aceptado_antes_del_vin_iso():
    ok, bad = validate_ingresos(pd.DataFrame([_ingreso("CBD-3", "AB1234567", 1985)]), CFG)
    assert len(ok) == 1 and bad.empty


def test_chasis_legacy_rechazado_si_el_auto_ya_lleva_vin_iso():
    ok, bad = validate_ingresos(pd.DataFrame([_ingreso("CBD-4", "AB1234567", 2010)]), CFG)
    assert ok.empty and len(bad) == 1


# --- cuarentena en cascada --------------------------------------------------------------------

def test_cuarentena_en_cascada_vehiculo_piezas_ventas():
    """Mismo encadenamiento que ingest/desarmadero.py: vehículo rechazado -> piezas -> ventas."""
    vin_malo = VIN_OK[:5] + "O" + VIN_OK[6:]
    _, ing_bad = validate_ingresos(pd.DataFrame([_ingreso("CBD-OK", VIN_OK, 2010),
                                                 _ingreso("CBD-MALO", vin_malo, 2010)]), CFG)
    certificados_rechazados = set(ing_bad["certificado_baja"])

    desmontajes = pd.DataFrame([
        {"codigo_pieza": "CIP-1", "certificado_baja": "CBD-OK", "autoparte_id": 7, "estado": "A"},
        {"codigo_pieza": "CIP-2", "certificado_baja": "CBD-MALO", "autoparte_id": 7, "estado": "A"},
    ])
    des_ok, des_bad = validate_desmontajes(desmontajes, ids_recuperables={7},
                                           certificados_rechazados=certificados_rechazados)
    assert des_ok["codigo_pieza"].tolist() == ["CIP-1"]
    assert des_bad["motivo_cuarentena"].tolist() == ["pieza de un vehículo rechazado en el ingreso"]

    ventas = pd.DataFrame([{"codigo_pieza": "CIP-1", "precio_usd": 100.0},
                           {"codigo_pieza": "CIP-2", "precio_usd": 100.0}])
    ven_ok, ven_bad = validate_ventas(ventas, codigos_rechazados=set(des_bad["codigo_pieza"]))
    assert ven_ok["codigo_pieza"].tolist() == ["CIP-1"]
    assert ven_bad["motivo_cuarentena"].tolist() == ["venta de una pieza rechazada en el desmontaje"]


# --- limpieza de marcas (espejo de la macro dbt) ------------------------------------------------

@pytest.mark.parametrize("original, esperado", [
    ("CITROËN", "CITROEN"),
    ("PEUGEOT (104)", "PEUGEOT"),
    ("-044-FIAT", "FIAT"),
    (".RENAULT", "RENAULT"),
    ("VOLKSWAGEN.", "VOLKSWAGEN"),
    ("MERCEDES  BENZ", "MERCEDES BENZ"),
    ("MERCEDES BENZ/BUSSCAR", "MERCEDES BENZ/BUSSCAR"),   # carrocero: no se toca
    ("RENAULT 4-L", "RENAULT 4-L"),                       # marca + modelo: no se toca
])
def test_limpiar_marca(original, esperado):
    assert limpiar_marca(original) == esperado
