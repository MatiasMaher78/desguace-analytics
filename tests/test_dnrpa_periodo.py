"""Modo por período de la ingesta DNRPA: idempotencia, aislamiento entre particiones y alerta.

Rápidos y sin red: la "fuente" es un DataFrame armado con filas de la muestra versionada
(solo lectura) y todo se escribe en un directorio temporal.
"""
import hashlib
from pathlib import Path

import pandas as pd
import pytest

import dnrpa

SAMPLE_CSV = Path(__file__).resolve().parent.parent / "data" / "sample" / "dnrpa-bajas-autos-202608.csv"
CFG = {"ingesta": {"meses_dnrpa": 12, "periodos_relectura": 2},
       "calidad": {"umbral_caida_volumen_mensual": 0.30}}


@pytest.fixture(scope="module")
def plantilla() -> pd.DataFrame:
    # Solo filas válidas: la muestra trae algunas defectuosas a propósito (van a cuarentena)
    # y acá se quiere contar filas exactas por partición.
    ok, _ = dnrpa.validate_dnrpa(pd.read_csv(SAMPLE_CSV, dtype=str, encoding="utf-8"))
    return ok.reset_index(drop=True)


def mes(plantilla: pd.DataFrame, periodo: str, frac: float = 1.0) -> pd.DataFrame:
    """Las filas de la plantilla movidas al período pedido (día 10), recortadas a `frac`."""
    df = plantilla.head(int(len(plantilla) * frac)).copy()
    df["tramite_fecha"] = f"{periodo}-10"
    return df


class Fuente:
    """Fuente DNRPA falsa: un DataFrame por período, editable entre corridas."""

    def __init__(self, plantilla, periodos, **fracs):
        self.plantilla = plantilla
        self.meses = {p: mes(plantilla, p, fracs.get(f"p{p.replace('-', '_')}", 1.0)) for p in periodos}

    def set(self, periodo: str, frac: float) -> None:
        self.meses[periodo] = mes(self.plantilla, periodo, frac)

    def __call__(self) -> pd.DataFrame:
        return pd.concat(self.meses.values(), ignore_index=True)


@pytest.fixture
def lake(tmp_path, monkeypatch):
    raw, quarantine = tmp_path / "raw", tmp_path / "quarantine"
    monkeypatch.setattr(dnrpa, "RAW", raw)
    monkeypatch.setattr(dnrpa, "QUARANTINE", quarantine)
    monkeypatch.setattr("contracts.QUARANTINE", quarantine)
    monkeypatch.setattr(dnrpa, "load_config", lambda: CFG)
    return raw / "dnrpa_bajas"


def usar(monkeypatch, fuente: Fuente) -> None:
    monkeypatch.setattr(dnrpa, "read_sample", fuente)


def huellas(raw_dir: Path) -> dict[str, tuple[str, int]]:
    """Por partición: hash del contenido y mtime (para detectar reescrituras con el mismo dato)."""
    out = {}
    for f in sorted(raw_dir.glob("periodo=*/part-0.parquet")):
        out[f.parent.name.split("=")[1]] = (hashlib.sha256(f.read_bytes()).hexdigest(), f.stat().st_mtime_ns)
    return out


def cargar(fuente_periodos, monkeypatch, plantilla, **fracs):
    fuente = Fuente(plantilla, fuente_periodos, **fracs)
    usar(monkeypatch, fuente)
    for p in fuente_periodos:
        dnrpa.run_periodo("sample", 12, p, relectura=0)
    return fuente


# --- aislamiento e idempotencia -----------------------------------------------------------------

PERIODOS = ["2026-06", "2026-07", "2026-08", "2026-09", "2026-10"]


def test_reprocesar_un_periodo_no_toca_los_demas(lake, monkeypatch, plantilla):
    fuente = cargar(PERIODOS, monkeypatch, plantilla)
    antes = huellas(lake)

    fuente.set("2026-08", 0.9)  # la DNRPA corrigió agosto
    res = dnrpa.run_periodo("sample", 12, "2026-08", relectura=0)

    despues = huellas(lake)
    assert res["periodos"] == {"2026-08": int(len(plantilla) * 0.9)}
    assert res["conteos_previos"] == {"2026-08": len(plantilla)}
    assert despues["2026-08"][0] != antes["2026-08"][0]
    for p in ("2026-06", "2026-07", "2026-09", "2026-10"):
        assert despues[p] == antes[p], f"la partición {p} se reescribió"


def test_reprocesar_el_mismo_periodo_es_idempotente(lake, monkeypatch, plantilla):
    cargar(PERIODOS, monkeypatch, plantilla)
    dnrpa.run_periodo("sample", 12, "2026-09", relectura=0)
    primera = {p: h for p, (h, _) in huellas(lake).items()}
    dnrpa.run_periodo("sample", 12, "2026-09", relectura=0)
    segunda = {p: h for p, (h, _) in huellas(lake).items()}
    assert primera == segunda
    assert len(pd.read_parquet(lake / "periodo=2026-09")) == len(plantilla)  # sin duplicados


def test_relectura_reescribe_solo_los_meses_previos_pedidos(lake, monkeypatch, plantilla):
    cargar(PERIODOS, monkeypatch, plantilla)
    antes = huellas(lake)
    res = dnrpa.run_periodo("sample", 12, "2026-10", relectura=2)
    despues = huellas(lake)
    assert list(res["periodos"]) == ["2026-08", "2026-09", "2026-10"]
    assert despues["2026-06"] == antes["2026-06"]
    assert despues["2026-07"] == antes["2026-07"]


def test_relectura_por_defecto_sale_de_la_config(lake, monkeypatch, plantilla):
    cargar(PERIODOS, monkeypatch, plantilla)
    res = dnrpa.run_periodo("sample", 12, "2026-10")  # CFG: periodos_relectura = 2
    assert list(res["periodos"]) == ["2026-08", "2026-09", "2026-10"]


def test_periodo_fuera_de_la_ventana_se_rechaza(lake, monkeypatch, plantilla):
    cargar(PERIODOS, monkeypatch, plantilla)
    antes = huellas(lake)
    with pytest.raises(dnrpa.PeriodoFueraDeVentana, match="meses_dnrpa"):
        dnrpa.run_periodo("sample", 3, "2026-07", relectura=0)  # ventana de 3: 2026-08 a 2026-10
    assert huellas(lake) == antes


def test_periodo_nuevo_poda_lo_que_sale_de_la_ventana(lake, monkeypatch, plantilla):
    fuente = cargar(["2026-08", "2026-09", "2026-10"], monkeypatch, plantilla)
    fuente.set("2026-11", 1.0)
    dnrpa.run_periodo("sample", 3, "2026-11", relectura=0)
    assert sorted(huellas(lake)) == ["2026-09", "2026-10", "2026-11"]


def test_periodo_no_publicado_no_borra_nada(lake, monkeypatch, plantilla):
    cargar(PERIODOS, monkeypatch, plantilla)
    antes = huellas(lake)
    res = dnrpa.run_periodo("sample", 12, "2026-11", relectura=0)  # la fuente no trae noviembre
    assert res["periodo_no_publicado"] is True
    assert res["periodos"] == {}
    assert huellas(lake) == antes


def test_periodo_invalido(lake):
    with pytest.raises(ValueError, match="AAAA-MM"):
        dnrpa.run_periodo("sample", 12, "2026-13", relectura=0)


# --- una sola fuente por lake -------------------------------------------------------------------

def test_no_mezcla_sample_con_remote(lake, monkeypatch, plantilla):
    cargar(PERIODOS, monkeypatch, plantilla)
    assert (lake / dnrpa.MARCA_FUENTE).read_text(encoding="utf-8") == "sample"
    antes = huellas(lake)
    monkeypatch.setattr(dnrpa, "read_remote_periodos", lambda periodos: mes(plantilla, "2026-11"))
    with pytest.raises(dnrpa.FuenteDistinta, match="sin --periodo"):
        dnrpa.run_periodo("remote", 12, "2026-11", relectura=0)
    assert huellas(lake) == antes


def test_lake_sin_marca_de_fuente_no_se_mezcla(lake, monkeypatch, plantilla):
    cargar(["2026-09", "2026-10"], monkeypatch, plantilla)
    (lake / dnrpa.MARCA_FUENTE).unlink()  # lake de una versión anterior del pipeline
    with pytest.raises(dnrpa.FuenteDistinta, match="desconocida"):
        dnrpa.run_periodo("sample", 12, "2026-10", relectura=0)


def test_la_marca_no_es_una_particion(lake, monkeypatch, plantilla):
    cargar(["2026-09", "2026-10"], monkeypatch, plantilla)
    # pyarrow (y el simulador) leen el directorio sin tropezar con la marca
    assert len(pd.read_parquet(lake)) == 2 * len(plantilla)


# --- alerta de volumen en modo por período ------------------------------------------------------

def test_alerta_compara_el_objetivo_contra_los_periodos_anteriores(lake, monkeypatch, plantilla):
    # 09 y 10 normales en disco; agosto llega recortado: se compara contra 06 y 07
    fuente = cargar(PERIODOS, monkeypatch, plantilla)
    fuente.set("2026-08", 0.4)
    res = dnrpa.run_periodo("sample", 12, "2026-08", relectura=0)
    total = [a for a in res["alertas_volumen"] if a["tramite_tipo"] == "TOTAL"]
    assert total and total[0]["periodo"] == "2026-08"
    assert total[0]["promedio"] == len(plantilla)


def test_alerta_no_usa_periodos_posteriores_al_objetivo(lake, monkeypatch, plantilla):
    # octubre está recortado en disco, pero reprocesar agosto (normal) no mira octubre
    cargar(PERIODOS, monkeypatch, plantilla, p2026_10=0.4)
    res = dnrpa.run_periodo("sample", 12, "2026-08", relectura=0)
    assert res["alertas_volumen"] == []


def test_alerta_necesita_dos_periodos_anteriores(lake, monkeypatch, plantilla):
    fuente = cargar(["2026-07", "2026-08"], monkeypatch, plantilla)
    fuente.set("2026-08", 0.1)
    res = dnrpa.run_periodo("sample", 12, "2026-08", relectura=0)
    assert res["alertas_volumen"] == []


# --- helpers ------------------------------------------------------------------------------------

@pytest.mark.parametrize("periodo, n, esperado", [
    ("2026-03", -2, "2026-01"),
    ("2026-01", -1, "2025-12"),
    ("2025-12", 1, "2026-01"),
    ("2026-10", -11, "2025-11"),
])
def test_sumar_meses(periodo, n, esperado):
    assert dnrpa.sumar_meses(periodo, n) == esperado
