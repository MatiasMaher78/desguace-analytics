"""Gráficos del README a partir de data/warehouse.duckdb.

    python pipeline.py --source remote   # el gráfico de provincias necesita el dato real
    python docs/make_charts.py

Genera en docs/img/ dos gráficos, en español e inglés:
  recupero_por_provincia_{es,en}.png  % de bajas con recupero de piezas (DNRPA), Entre Ríos resaltada
  margen_por_autoparte_{es,en}.png    ranking de margen esperado por pieza, color por recomendación

Variante sin provincia resaltada (todas las barras del mismo color, con el promedio del país),
para usar el gráfico fuera del contexto del desarmadero:
    python docs/make_charts.py --neutral [--desde 2025-11 --hasta 2026-09]
  recupero_por_provincia_neutral_{es,en}.png
--desde/--hasta fijan el rango de períodos (AAAA-MM) para reproducir un corte publicado.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "img"
PROVINCIA_DESTACADA = "Entre Ríos"   # provincia del desarmadero (config/supuestos.yml)

# Paleta validada (categórica, slots 1-3) y tintas neutras
AZUL, NARANJA, AQUA = "#257de0", "#f47230", "#00b894"
NEUTRO, TINTA, TINTA_2, GRILLA, EJE = "#c2c2c2", "#191919", "#666666", "#e7e7e7", "#c2c2c2"

TEXTOS = {
    "es": {
        "prov_titulo": "Bajas de autos con recuperación de piezas, por provincia",
        "prov_sub": "DNRPA, {periodos} · entre paréntesis, cantidad de bajas · excluye períodos incompletos",
        "prov_x": "% de bajas con recuperación de piezas",
        "promedio": "País: {pct}%",
        "sin_prov": "Sin provincia",
        "marg_titulo": "Margen esperado por pieza desmontada",
        "marg_sub": "Operación simulada con vehículos reales de la DNRPA · USD",
        "marg_x": "USD por pieza desmontada (tasa de venta × margen − costo de las que no se venden)",
        "rec": {"desmontar siempre": "Desmontar siempre",
                "desmontar si el estado es A/B": "Desmontar si está en estado A/B",
                "no conviene: a compactación": "No conviene: a compactación"},
    },
    "en": {
        "prov_titulo": "Vehicle deregistrations with parts recovery, by province",
        "prov_sub": "DNRPA, {periodos} · number of deregistrations in brackets · incomplete periods excluded",
        "prov_x": "% of deregistrations with parts recovery",
        "promedio": "Country: {pct}%",
        "sin_prov": "No province",
        "marg_titulo": "Expected margin per dismantled part",
        "marg_sub": "Simulated operation using real DNRPA vehicles · USD",
        "marg_x": "USD per dismantled part (sell-through × margin − cost of unsold units)",
        "rec": {"desmontar siempre": "Always dismantle",
                "desmontar si el estado es A/B": "Dismantle if condition A/B",
                "no conviene: a compactación": "Not worth it: compactor"},
    },
}
# Nombres del listado legal (seed) en inglés, para el gráfico del README en inglés
PIEZAS_EN = {
    "Alternador": "Alternator", "Bobina de encendido": "Ignition coil", "Bomba de agua": "Water pump",
    "Bomba de nafta": "Fuel pump", "Bomba inyectora": "Diesel injection pump",
    "Caja de transferencia (4x4)": "Transfer case (4x4)", "Caja de velocidades": "Gearbox", "Capot": "Bonnet",
    "Carburador": "Carburettor", "Compresor de aire acondicionado": "A/C compressor",
    "Condensador": "A/C condenser", "Aire acondicionado": "A/C unit", "Electroventilador": "Radiator fan",
    "Grilla delantera": "Front grille", "Guardabarros delantero": "Front wing",
    "Instrumental de tablero": "Dashboard gauges", "Intercooler": "Intercooler",
    "Modulo de inyeccion": "Engine control unit", "Motor de arranque": "Starter motor",
    "Motor semiarmado": "Engine (semi-assembled)", "Porton trasero": "Tailgate", "Puerta": "Door",
    "Radiador": "Radiator", "Radiador de aceite": "Oil cooler", "Tablero de instrumentos": "Dashboard",
    "Tapa de baul": "Boot lid", "Tapizado de techo": "Headliner", "Tapizados de puertas": "Door trims",
    "Turbo compresor": "Turbocharger", "Volante de motor": "Flywheel",
}


def _num(v: float, lang: str, decimales: int = 1) -> str:
    s = f"{v + 0.0:,.{decimales}f}"   # + 0.0 evita "-0"
    return s.translate(str.maketrans(",.", ".,")) if lang == "es" else s


COLOR_REC = {"desmontar siempre": AZUL, "desmontar si el estado es A/B": NARANJA,
             "no conviene: a compactación": AQUA}


def _estilo(ax):
    for lado in ("top", "right", "left"):
        ax.spines[lado].set_visible(False)
    ax.spines["bottom"].set_color(EJE)
    ax.tick_params(colors=TINTA_2, length=0)
    ax.xaxis.grid(True, color=GRILLA, linewidth=0.8)
    ax.set_axisbelow(True)


def _titulos(fig, titulo, subtitulo):
    fig.text(0.01, 0.985, titulo, ha="left", va="top", fontsize=13, weight="bold", color=TINTA)
    fig.text(0.01, 0.945, subtitulo, ha="left", va="top", fontsize=9, color=TINTA_2)


def recupero_por_provincia(con, lang: str, neutral: bool = False,
                           desde: str | None = None, hasta: str | None = None) -> Path:
    t = TEXTOS[lang]
    filtro = "not periodo_posiblemente_incompleto and periodo between ? and ?"
    rango = [desde or "0000-00", hasta or "9999-99"]
    rows = con.execute(f"""
        select coalesce(provincia, '-') as provincia, sum(bajas_total) as bajas,
               100.0 * sum(bajas_con_recuperacion) / sum(bajas_total) as pct
        from kpis.kpi_mercado_bajas where {filtro}
        group by 1 order by pct""", rango).fetchall()
    pais, periodos = con.execute(f"""
        select 100.0 * sum(bajas_con_recuperacion) / sum(bajas_total),
               min(periodo) || ' – ' || max(periodo)
        from kpis.kpi_mercado_bajas where {filtro}""", rango).fetchone()
    destacada = None if neutral else PROVINCIA_DESTACADA

    nombres = {"Ciudad Autónoma de Buenos Aires": "CABA", "-": t["sin_prov"]}
    etiquetas = [f"{nombres.get(p, p)} ({_num(b, lang, 0)})" for p, b, _ in rows]
    colores = [AZUL if neutral or p == destacada else NEUTRO for p, _, _ in rows]

    fig, ax = plt.subplots(figsize=(8, 7.6), dpi=150)
    fig.subplots_adjust(left=0.30, right=0.95, top=0.88, bottom=0.08)
    y = range(len(rows))
    ax.barh(y, [r[2] for r in rows], height=0.72, color=colores)
    ax.set_yticks(list(y), etiquetas, fontsize=8.5)
    for i, (p, _, pct) in enumerate(rows):
        if p == destacada:
            ax.get_yticklabels()[i].set_color(TINTA)
            ax.get_yticklabels()[i].set_weight("bold")
            ax.text(pct + 0.8, i, f"{_num(pct, lang)}%", va="center", fontsize=9, weight="bold", color=TINTA)
    # promedio del país como referencia, con su etiqueta en una franja libre arriba de las barras
    ax.axvline(pais, color=TINTA_2, linewidth=1, linestyle=(0, (4, 3)))
    ax.text(pais + 0.8, len(rows) + 0.15, t["promedio"].format(pct=_num(pais, lang)),
            fontsize=9, color=TINTA_2, va="center")
    ax.set_xlim(0, 100)
    ax.set_ylim(-0.6, len(rows) + 0.6)
    ax.set_xlabel(t["prov_x"], color=TINTA_2, fontsize=9)
    _estilo(ax)
    _titulos(fig, t["prov_titulo"], t["prov_sub"].format(periodos=periodos))
    out = OUT / f"recupero_por_provincia{'_neutral' if neutral else ''}_{lang}.png"
    fig.savefig(out, facecolor="white")
    plt.close(fig)
    return out


def margen_por_autoparte(con, lang: str) -> Path:
    t = TEXTOS[lang]
    rows = con.execute("""
        select nombre, margen_esperado_por_pieza_usd, recomendacion
        from kpis.kpi_rotacion_autopartes order by margen_esperado_por_pieza_usd""").fetchall()

    fig, ax = plt.subplots(figsize=(8, 8.4), dpi=150)
    fig.subplots_adjust(left=0.30, right=0.95, top=0.86, bottom=0.08)
    y = list(range(len(rows)))
    valores = [r[1] for r in rows]
    ax.barh(y, valores, height=0.72, color=[COLOR_REC[r[2]] for r in rows])
    nombres = [PIEZAS_EN.get(r[0], r[0]) if lang == "en" else r[0] for r in rows]
    ax.set_yticks(y, nombres, fontsize=8.5)
    tope = max(valores)
    for i, v in enumerate(valores):  # el valor en cada barra: es lo que se lee en un ranking
        etiqueta = _num(v, lang, 0 if abs(v) >= 10 else 1)
        ax.text(v + tope * 0.01 if v >= 0 else v - tope * 0.01, i, etiqueta, va="center",
                ha="left" if v >= 0 else "right", fontsize=7.5, color=TINTA_2)
    ax.axvline(0, color=EJE, linewidth=1)
    ax.set_xlim(min(valores) - tope * 0.08, tope * 1.1)
    ax.set_ylim(-0.6, len(rows) - 0.4)
    ax.set_xlabel(t["marg_x"], color=TINTA_2, fontsize=9)
    _estilo(ax)
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in COLOR_REC.values()]
    fig.legend(handles, [t["rec"][k] for k in COLOR_REC], loc="upper left", bbox_to_anchor=(0.005, 0.925),
               ncol=3, frameon=False, fontsize=8.5, labelcolor=TINTA_2, handlelength=1, handleheight=1)
    _titulos(fig, t["marg_titulo"], t["marg_sub"])
    out = OUT / f"margen_por_autoparte_{lang}.png"
    fig.savefig(out, facecolor="white")
    plt.close(fig)
    return out


def parse_args(argv=None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Gráficos del README a partir de data/warehouse.duckdb")
    ap.add_argument("--neutral", action="store_true",
                    help="solo el gráfico de provincias, sin resaltar ninguna (sufijo _neutral)")
    ap.add_argument("--desde", metavar="AAAA-MM", help="primer período del gráfico de provincias")
    ap.add_argument("--hasta", metavar="AAAA-MM", help="último período del gráfico de provincias")
    return ap.parse_args(argv)


def main(argv=None) -> None:
    args = parse_args(argv)
    OUT.mkdir(parents=True, exist_ok=True)
    plt.rcParams["font.family"] = ["Segoe UI", "DejaVu Sans", "sans-serif"]
    con = duckdb.connect(str(ROOT / "data" / "warehouse.duckdb"), read_only=True)
    try:
        for lang in TEXTOS:
            out = [recupero_por_provincia(con, lang, args.neutral, args.desde, args.hasta)]
            if not args.neutral:
                out.append(margen_por_autoparte(con, lang))
            for o in out:
                print("generado:", o.relative_to(ROOT))
    finally:
        con.close()


if __name__ == "__main__":
    main()
