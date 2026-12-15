"""docs/make_charts.py: el gráfico de márgenes no se rompe con piezas sin ventas en el período."""
import importlib.util
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("matplotlib")

_RUTA = Path(__file__).resolve().parent.parent / "docs" / "make_charts.py"
_spec = importlib.util.spec_from_file_location("make_charts", _RUTA)
make_charts = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(make_charts)


def test_separar_sin_ventas():
    rows = [("Alternador", 35.0, "desmontar si el estado es A/B", 4),
            ("Carburador", None, "no conviene: a compactación", 0),
            ("Bomba de agua", -2.5, "no conviene: a compactación", 1),
            ("Capot", None, "no conviene: a compactación", 0)]
    ranking, sin_ventas = make_charts.separar_sin_ventas(rows)
    assert ranking == [("Alternador", 35.0, "desmontar si el estado es A/B"),
                       ("Bomba de agua", -2.5, "no conviene: a compactación")]
    assert sin_ventas == ["Capot", "Carburador"]


def _warehouse(vendidas_carburador):
    con = duckdb.connect()
    con.execute("create schema kpis")
    con.execute("""create table kpis.kpi_rotacion_autopartes
                   (nombre varchar, margen_esperado_por_pieza_usd double, recomendacion varchar, vendidas int)""")
    con.execute("insert into kpis.kpi_rotacion_autopartes values (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)",
                ["Motor semiarmado", 400.0, "desmontar siempre", 12,
                 "Alternador", 15.0, "desmontar si el estado es A/B", 5,
                 "Carburador", None if vendidas_carburador == 0 else -3.0,
                 "no conviene: a compactación", vendidas_carburador])
    return con


@pytest.fixture
def textos(tmp_path, monkeypatch):
    """Escribe los gráficos en tmp_path y junta los textos sueltos de la figura (títulos, nota al pie)."""
    monkeypatch.setattr(make_charts, "OUT", tmp_path)
    vistos, original = [], make_charts.plt.Figure.text

    def text(self, x, y, s, *args, **kwargs):
        vistos.append(s)
        return original(self, x, y, s, *args, **kwargs)

    monkeypatch.setattr(make_charts.plt.Figure, "text", text)
    return vistos


@pytest.mark.parametrize("lang", ["es", "en"])
def test_grafico_margen_con_piezas_sin_ventas(tmp_path, textos, lang):
    out = make_charts.margen_por_autoparte(_warehouse(vendidas_carburador=0), lang)
    assert out == tmp_path / f"margen_por_autoparte_{lang}.png" and out.stat().st_size > 0
    nota = {"es": "Sin ventas en el período: Carburador", "en": "No sales in the period: Carburettor"}[lang]
    assert nota in textos


def test_grafico_margen_sin_nota_si_todas_venden(textos):
    make_charts.margen_por_autoparte(_warehouse(vendidas_carburador=2), "es")
    assert not any(s.startswith("Sin ventas") for s in textos)
