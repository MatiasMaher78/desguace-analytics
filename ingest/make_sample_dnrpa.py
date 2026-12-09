"""Genera una MUESTRA SINTÉTICA con el esquema exacto del dataset real
"DNRPA. Bajas de autos" (datos.jus.gob.ar), para que el repo corra sin internet.

Los valores son inventados; las columnas, tipos y valores posibles respetan el
diccionario de datos oficial. Para datos reales: python pipeline.py --source remote
"""
from __future__ import annotations

import random
import zlib
from datetime import date, timedelta

import pandas as pd

from common import SAMPLE

TRAMITES = [
    ("AUTOMOTOR - BAJA C/RECUPERACION DE PIEZAS", 0.30),
    ("AUTOMOTOR - BAJA P/DEST/SIN/DESG/ENVEJ.", 0.62),  # con punto final, como el dato real
    ("AUTOMOTOR - BAJA P/EXPORT. DEFINITIVA", 0.08),
]

# marca, modelo, tipo, rango de años-modelo, origen
MODELOS = [
    ("VOLKSWAGEN", "GOL 1.6", "SEDAN 5 PUERTAS", (1995, 2014), "N"),
    ("VOLKSWAGEN", "AMAROK 2.0 TDI 4X4", "PICK-UP", (2010, 2020), "N"),
    ("VOLKSWAGEN", "SURAN 1.6", "RURAL 5 PUERTAS", (2006, 2018), "I"),
    ("FIAT", "PALIO 1.4 FIRE", "SEDAN 5 PUERTAS", (1997, 2016), "N"),
    ("FIAT", "SIENA 1.4", "SEDAN 4 PUERTAS", (1997, 2016), "N"),
    ("FIAT", "128 SUPER EUROPA", "SEDAN 4 PUERTAS", (1975, 1990), "N"),
    ("RENAULT", "12 TL", "SEDAN 4 PUERTAS", (1971, 1994), "N"),
    ("RENAULT", "CLIO 1.2", "SEDAN 5 PUERTAS", (1996, 2016), "N"),
    ("RENAULT", "KANGOO 1.5 DCI", "FURGON", (1999, 2018), "N"),
    ("FORD", "FALCON 3.0", "SEDAN 4 PUERTAS", (1970, 1991), "N"),
    ("FORD", "RANGER 3.2 TDCI 4X4", "PICK-UP", (2012, 2022), "N"),
    ("FORD", "FIESTA 1.6", "SEDAN 5 PUERTAS", (2003, 2019), "I"),
    ("CHEVROLET", "CORSA CLASSIC 1.4", "SEDAN 4 PUERTAS", (2002, 2016), "N"),
    ("CHEVROLET", "S10 2.8 TD 4X4", "PICK-UP", (2012, 2022), "I"),
    ("PEUGEOT", "504 GR", "SEDAN 4 PUERTAS", (1970, 1999), "N"),
    ("PEUGEOT", "206 1.4", "SEDAN 5 PUERTAS", (1999, 2014), "N"),
    ("PEUGEOT", "PARTNER 1.6 HDI", "FURGON", (2005, 2020), "N"),
    ("TOYOTA", "HILUX 3.0 TD 4X4", "PICK-UP", (2005, 2022), "N"),
    ("TOYOTA", "COROLLA 1.8", "SEDAN 4 PUERTAS", (2003, 2020), "I"),
    ("CITROEN", "C3 1.4", "SEDAN 5 PUERTAS", (2003, 2018), "I"),
    ("CITROEN", "BERLINGO 1.6 HDI", "FURGON", (2005, 2020), "N"),
]
PESOS_MODELO = [9, 3, 2, 8, 5, 4, 5, 4, 3, 4, 2, 3, 6, 2, 4, 5, 2, 3, 2, 3, 2]

PROVINCIAS = [
    ("Buenos Aires", 6, ["La Plata", "Mar del Plata", "Bahía Blanca", "Quilmes"], 35),
    ("Ciudad Autónoma de Buenos Aires", 2, ["CABA"], 10),
    ("Córdoba", 14, ["Córdoba", "Río Cuarto", "Villa María"], 12),
    ("Santa Fe", 82, ["Rosario", "Santa Fe", "Rafaela"], 12),
    ("Entre Ríos", 30, ["Paraná", "Concordia", "Gualeguaychú"], 6),
    ("Mendoza", 50, ["Mendoza", "San Rafael"], 6),
    ("Tucumán", 90, ["San Miguel de Tucumán"], 4),
    ("Neuquén", 58, ["Neuquén"], 3),
]

TASA_ANIO_INVALIDO = 0.01

TIPO_CODIGO = {"SEDAN 4 PUERTAS": "04", "SEDAN 5 PUERTAS": "05", "PICK-UP": "11",
               "RURAL 5 PUERTAS": "07", "FURGON": "13"}


def _rand_date(y: int, m: int, rng: random.Random) -> date:
    start = date(y, m, 1)
    end = (date(y + (m == 12), m % 12 + 1, 1)) - timedelta(days=1)
    d = start + timedelta(days=rng.randint(0, (end - start).days))
    while d.weekday() >= 5:  # los registros seccionales no atienden fines de semana
        d -= timedelta(days=1)
        if d < start:
            d = start + timedelta(days=2)
    return d


def generate_month(year: int, month: int, n: int, seed: int) -> pd.DataFrame:
    rng = random.Random(seed)
    rows = []
    for _ in range(n):
        tramite = rng.choices([t for t, _ in TRAMITES], [w for _, w in TRAMITES])[0]
        marca, modelo, tipo, (a0, a1), origen = rng.choices(MODELOS, PESOS_MODELO)[0]
        anio = rng.randint(a0, a1)
        prov, prov_id, localidades, _ = rng.choices(PROVINCIAS, [p[3] for p in PROVINCIAS])[0]
        loc = rng.choice(localidades)
        juridica = rng.random() < 0.18
        rows.append({
            "tramite_tipo": tramite,
            "tramite_fecha": _rand_date(year, month, rng).isoformat(),
            "fecha_inscripcion_inicial": date(anio, rng.randint(1, 12), rng.randint(1, 28)).isoformat(),
            "registro_seccional_codigo": prov_id * 1000 + rng.randint(1, 40),
            "registro_seccional_descripcion": f"{loc.upper()} N° {rng.randint(1, 9)}",
            "registro_seccional_provincia": prov,
            "automotor_origen": origen,
            "automotor_anio_modelo": anio,
            "automotor_tipo_codigo": TIPO_CODIGO[tipo],
            "automotor_tipo_descripcion": tipo,
            "automotor_marca_codigo": marca[:3],
            "automotor_marca_descripcion": marca,
            "automotor_modelo_codigo": f"{zlib.crc32(modelo.encode()) % 1000:03d}",
            "automotor_modelo_descripcion": modelo,
            "automotor_uso_codigo": "1",
            "automotor_uso_descripcion": "Privado",
            "titular_tipo_persona": "Jurídica" if juridica else "Física",
            "titular_domicilio_localidad": loc,
            "titular_domicilio_provincia": prov,
            "titular_genero": "No aplica" if juridica else rng.choice(["Masculino", "Femenino"]),
            "titular_anio_nacimiento": None if juridica else rng.randint(1940, 2000),
            "titular_pais_nacimiento": "No aplica" if juridica else "ARGENTINA",
            "titular_porcentaje_titularidad": 100,
            "titular_domicilio_provincia_id": f"{prov_id:02d}",
            "titular_pais_nacimiento_id": None if juridica else "ARG",
        })
        # El dato real trae ~1% de años-modelo vacíos o truncados ("20"): la cuarentena los aparta
        if rng.random() < TASA_ANIO_INVALIDO:
            rows[-1]["automotor_anio_modelo"] = rng.choice([None, "20"])
    df = pd.DataFrame(rows)
    df["titular_anio_nacimiento"] = df["titular_anio_nacimiento"].astype("Int64")
    return df


def main() -> None:
    SAMPLE.mkdir(parents=True, exist_ok=True)
    # Volumen estable: la muestra pasa limpia. La alerta se demuestra con --simulate-outage.
    for i, (y, m, n) in enumerate([(2026, 8, 2400), (2026, 9, 2300), (2026, 10, 2450)]):
        df = generate_month(y, m, n, seed=100 + i)
        out = SAMPLE / f"dnrpa-bajas-autos-{y}{m:02d}.csv"
        df.to_csv(out, index=False, encoding="utf-8", lineterminator="\n")  # mismo archivo en Windows y Linux
        print(f"muestra escrita: {out.name} ({len(df)} filas)")


if __name__ == "__main__":
    main()
