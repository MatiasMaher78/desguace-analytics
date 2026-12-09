"""Simula la operación diaria de un desarmadero inscripto en el RUDAC.

Toma como materia prima vehículos REALES de la DNRPA dados de baja con recuperación
de piezas y genera, por día, un JSON con tres tipos de evento:
  ingresos     -> vehículo que entra al desarmadero (con su Certificado de Baja y Desarme)
  desmontajes  -> pieza recuperada, con su código identificatorio
  ventas       -> pieza vendida (la factura debe llevar el código)

Las reglas de qué piezas se pueden sacar de qué vehículo salen del Decreto 536/2025
y de criterio técnico (un Falcon 1980 no tiene módulo de inyección ni turbo).
"""
from __future__ import annotations

import json
import random
import re
import shutil
from collections import defaultdict
from datetime import date, timedelta

import pandas as pd

from common import DBT_DIR, LANDING, RAW, get_logger, limpiar_marca, load_config, log

logger = get_logger("simulate_desarmadero")
CATALOGO = DBT_DIR / "seeds" / "autopartes_recuperables.csv"
WMI = DBT_DIR / "seeds" / "wmi_marcas.csv"
MARCAS_NORMALIZACION = DBT_DIR / "seeds" / "marcas_normalizacion.csv"  # el mismo seed que usa dbt
PROVINCIAS_ZONA = {"Entre Ríos", "Santa Fe", "Córdoba", "Buenos Aires"}
# El desarmadero trabaja con livianos: el catálogo de autopartes no aplica a camiones ni micros.
# La DNRPA escribe el tipo de muchas formas ("CHASIS C/CABINA", "CHASSIS CON CAB", "TRANS.DE PASAJEROS").
TIPOS_PESADOS = re.compile(
    r"TRACTOR|CHAS+IS|CAMION|OMNIBUS|MIDIBUS|MINIBUS|ACOPLADO|SEMIRREMOLQUE|TRANSP|TRANS\.|ISOTERMIC")

WMI_DESCONOCIDO = "000"
VIN_CHARS = "ABCDEFGHJKLMNPRSTUVWXYZ0123456789"
TRANSLIT = {**{str(d): d for d in range(10)},
            **dict(zip("ABCDEFGH", range(1, 9))), **dict(zip("JKLMN", range(1, 6))),
            "P": 7, "R": 9, **dict(zip("STUVWXYZ", range(2, 10)))}
PESOS_POS = [8, 7, 6, 5, 4, 3, 2, 10, 0, 9, 8, 7, 6, 5, 4, 3, 2]
COD_ANIO = "ABCDEFGHJKLMNPRSTVWXY123456789"  # ciclo de 30 años desde 1980


def vin_check_digit(vin: str) -> str:
    total = sum(TRANSLIT[c] * w for c, w in zip(vin, PESOS_POS))
    r = total % 11
    return "X" if r == 10 else str(r)


def make_vin(marca: str, origen: str, anio: int, rng: random.Random, wmis: pd.DataFrame) -> str:
    cands = wmis[wmis["marca"] == marca]
    pais = "Argentina" if origen == "N" else "Brasil"
    pref = cands[cands["pais_fabricacion"] == pais]
    # Marca fuera de wmi_marcas.csv: no se inventa un WMI plausible. "000" no está asignado
    # por la SAE; dbt marca estos vehículos como vin_formato = 'sin_wmi'.
    wmi = (pref if len(pref) else cands).iloc[0]["wmi"] if len(cands) else WMI_DESCONOCIDO
    vds = "".join(rng.choice(VIN_CHARS) for _ in range(5))
    anio_code = COD_ANIO[(anio - 1980) % 30]
    vis = anio_code + "".join(rng.choice(VIN_CHARS) for _ in range(7))
    vin = wmi + vds + "0" + vis
    return vin[:8] + vin_check_digit(vin) + vin[9:]


def make_chasis_legacy(rng: random.Random) -> str:
    return "".join(rng.choice("ABCDEFGHJKLMNPRSTUVWXYZ") for _ in range(2)) + \
        "".join(rng.choice("0123456789") for _ in range(rng.randint(6, 9)))


def atributos_tecnicos(row: pd.Series, rng: random.Random) -> dict:
    """Deduce el equipamiento a partir de lo que publica la DNRPA (modelo, tipo, año)."""
    modelo = str(row["automotor_modelo_descripcion"]).upper()
    tipo = str(row["automotor_tipo_descripcion"]).upper()
    anio = int(row["automotor_anio_modelo"])
    utilitario = bool(re.search(r"PICK|TODO TERRENO|FURGON", tipo))
    diesel = bool(re.search(r"TDI|TDCI|HDI|DCI|\bTD\b|DIESEL|\bD\b", modelo)) or (utilitario and rng.random() < 0.5)
    return {
        "diesel": diesel,
        "turbo": (diesel and anio >= 1998) or "TURBO" in modelo or "TSI" in modelo,
        "4x4": "4X4" in modelo or "TODO TERRENO" in tipo,
        "carburado": anio < 1995 and not diesel,
        "inyeccion": anio >= 1995,
        "con_aire": rng.random() < min(0.95, max(0.05, (anio - 1985) / 25)),
        "porton": bool(re.search(r"5 P|3 P|RURAL|FURGON|TODO TERRENO", tipo)),
        "baul": bool(re.search(r"4 P|SEDAN 2 P|COUPE", tipo)) or tipo.strip() == "SEDAN" or "PICK" in tipo,
    }


def aplica(regla: str, attrs: dict) -> bool:
    return regla == "todos" or attrs.get(regla, False)


def dias_habiles(desde: date, hasta: date):
    d = desde
    while d <= hasta:
        yield d
        d += timedelta(days=1)


def run(as_of: date | None = None, seed: int = 42, outage_last_day: bool = False) -> dict:
    cfg = load_config()
    rng = random.Random(seed)
    catalogo = pd.read_csv(CATALOGO)
    wmis = pd.read_csv(WMI)

    bajas = pd.read_parquet(RAW / "dnrpa_bajas")  # lee todas las particiones
    pool = bajas[(bajas["tramite_tipo"] == "AUTOMOTOR - BAJA C/RECUPERACION DE PIEZAS")
                 & (bajas["registro_seccional_provincia"].isin(PROVINCIAS_ZONA))].copy()
    pesados = pool["automotor_tipo_descripcion"].fillna("").str.upper().str.contains(TIPOS_PESADOS)
    if pesados.any():
        log(logger, "pool: excluidos vehículos pesados", excluidos=int(pesados.sum()), quedan=int((~pesados).sum()),
            tipos=pool.loc[pesados, "automotor_tipo_descripcion"].value_counts().head(10).to_dict())
    pool = pool[~pesados].copy()
    normalizacion = pd.read_csv(MARCAS_NORMALIZACION).set_index("marca_original")["marca"]
    marca = pool["automotor_marca_descripcion"].map(limpiar_marca)
    pool["automotor_marca_descripcion"] = marca.map(normalizacion).fillna(marca)
    pool["tramite_fecha"] = pd.to_datetime(pool["tramite_fecha"]).dt.date
    pool = pool.sort_values("tramite_fecha").reset_index(drop=True)
    if pool.empty:
        raise RuntimeError("No hay bajas con recuperación de piezas en la zona del desarmadero")

    inicio = pool["tramite_fecha"].min()
    ultimo = pool["tramite_fecha"].max()
    if as_of is None:  # fin del mes siguiente al último dato: reproducible, no depende de "hoy"
        as_of = (date(ultimo.year + (ultimo.month == 12), ultimo.month % 12 + 1, 1)
                 + timedelta(days=31)).replace(day=1) - timedelta(days=1)

    d_cfg, p_cfg, c_cfg = cfg["desarmadero"], cfg["piezas"], cfg["costos"]
    eventos = defaultdict(lambda: {"ingresos": [], "desmontajes": [], "ventas": []})
    usados: set[int] = set()
    seq_cert, seq_pieza = 0, 0


    for dia in dias_habiles(inicio, as_of):
        wd = dia.weekday()
        if wd == 6 and not d_cfg["trabaja_domingo"]:
            continue
        lam = d_cfg["vehiculos_por_dia_habil"] * (d_cfg["factor_sabado"] if wd == 5 else 1)
        # Solo pueden entrar vehículos cuya baja registral ya está hecha
        disponibles = pool[(pool["tramite_fecha"] <= dia) & (~pool.index.isin(usados))]
        # El taller trabaja con capacidad planificada: ~lam vehículos por día, con poca dispersión
        n_hoy = max(0, round(rng.gauss(lam, lam * 0.2)))
        for idx in disponibles.sample(min(n_hoy, len(disponibles)), random_state=rng.randint(0, 10**6)).index:
            usados.add(idx)
            v = pool.loc[idx]
            anio = int(v["automotor_anio_modelo"])
            edad = max(0, dia.year - anio)
            seq_cert += 1
            cert = f"CBD-{dia.year}-{seq_cert:06d}"
            rango = (c_cfg["compra_vehiculo_usd"]["hasta_10_anios"] if edad <= 10 else
                     c_cfg["compra_vehiculo_usd"]["de_11_a_20_anios"] if edad <= 20 else
                     c_cfg["compra_vehiculo_usd"]["mas_de_20_anios"])
            km = max(0, int(edad * cfg["vehiculo"]["km_por_anio"]
                            * (1 + rng.uniform(-1, 1) * cfg["vehiculo"]["km_ruido_pct"])))
            vin = (make_vin(v["automotor_marca_descripcion"], v["automotor_origen"], anio, rng, wmis)
                   if anio >= cfg["vehiculo"]["anio_vin_iso"] else make_chasis_legacy(rng))
            eventos[dia]["ingresos"].append({
                "certificado_baja": cert, "vin": vin,
                "marca": v["automotor_marca_descripcion"], "modelo": v["automotor_modelo_descripcion"],
                "tipo": v["automotor_tipo_descripcion"], "anio_modelo": anio,
                "origen": v["automotor_origen"], "provincia_registro": v["registro_seccional_provincia"],
                "tramite_fecha": v["tramite_fecha"].isoformat(),
                "km_odometro": km, "costo_compra_usd": round(rng.uniform(*rango), 2),
            })

            # Desmontaje: el día hábil siguiente al ingreso (primero se descontamina)
            attrs = atributos_tecnicos(v, rng)
            dia_desm = dia + timedelta(days=2 if dia.weekday() == 5 else 1)
            if dia_desm > as_of:
                continue
            depre = max(p_cfg["piso_depreciacion"], 1 - p_cfg["depreciacion_anual"] * edad)
            for _, pieza in catalogo.iterrows():
                if not aplica(pieza["aplica_a"], attrs):
                    continue
                for _ in range(int(pieza["max_por_vehiculo"])):
                    if rng.random() > p_cfg["prob_desmontar"]:
                        continue
                    seq_pieza += 1
                    codigo = f"CIP-{seq_pieza:09d}"
                    estado = rng.choices(list(p_cfg["prob_estado"]), list(p_cfg["prob_estado"].values()))[0]
                    eventos[dia_desm]["desmontajes"].append({
                        "codigo_pieza": codigo, "certificado_baja": cert,
                        "autoparte_id": int(pieza["autoparte_id"]), "estado": estado,
                        "horas_desmontaje": round(pieza["horas_desmontaje"] * rng.uniform(0.8, 1.3), 2),
                    })
                    crit = pieza["criticidad"]
                    if rng.random() < p_cfg["prob_venta_en_ventana"][crit]:
                        dia_venta = dia_desm + timedelta(days=int(rng.expovariate(1 / p_cfg["dias_medios_venta"][crit])))
                        if dia_venta.weekday() == 6:
                            dia_venta += timedelta(days=1)
                        if dia_venta <= as_of:
                            precio = rng.uniform(pieza["precio_min_usd"], pieza["precio_max_usd"])
                            precio *= p_cfg["factor_estado"][estado] * depre
                            eventos[dia_venta]["ventas"].append({
                                "codigo_pieza": codigo, "factura": f"B-0001-{seq_pieza:08d}",
                                "precio_usd": round(precio, 2),
                            })

    # Fallas inyectadas a propósito: la cuarentena tiene que atraparlas
    tasa = cfg["calidad"]["tasa_registros_defectuosos"]
    for dia, ev in eventos.items():
        for v in ev["ingresos"]:
            if rng.random() < tasa and len(v["vin"]) == 17:
                v["vin"] = v["vin"][:5] + "O" + v["vin"][6:]          # letra prohibida en VIN
        for p in ev["desmontajes"]:
            if rng.random() < tasa:
                p["autoparte_id"] = 99                                 # p.ej. airbag: no recuperable
        for s in ev["ventas"]:
            if rng.random() < tasa:
                s["codigo_pieza"] = None                               # factura sin código

    if outage_last_day:  # simula una caída de la fuente el último día hábil
        ultimo_dia = max(d for d in eventos if eventos[d]["ingresos"] or eventos[d]["desmontajes"])
        for k in eventos[ultimo_dia]:
            eventos[ultimo_dia][k] = eventos[ultimo_dia][k][: max(1, len(eventos[ultimo_dia][k]) // 5)]

    out_root = LANDING / "desarmadero"
    if out_root.exists():
        shutil.rmtree(out_root)
    for dia in sorted(eventos):
        folder = out_root / f"dt={dia.isoformat()}"
        folder.mkdir(parents=True, exist_ok=True)
        payload = {"desarmadero_id": d_cfg["id"], "fecha": dia.isoformat(), **eventos[dia]}
        (folder / "eventos.json").write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")

    resumen = {
        "dias": len(eventos), "desde": inicio.isoformat(), "hasta": as_of.isoformat(),
        "vehiculos": sum(len(e["ingresos"]) for e in eventos.values()),
        "piezas": sum(len(e["desmontajes"]) for e in eventos.values()),
        "ventas": sum(len(e["ventas"]) for e in eventos.values()),
    }
    log(logger, "eventos generados", **resumen)
    return resumen


if __name__ == "__main__":
    print(run())
