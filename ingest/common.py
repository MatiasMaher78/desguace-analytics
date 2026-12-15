"""Utilidades compartidas: rutas, configuración y logging estructurado (JSON por línea)."""
from __future__ import annotations

import json
import logging
import os
import re
import shutil
import sys
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
# Datos generados. DESGUACE_DATA_DIR permite sacarlos del repo (p. ej. a un volumen de Docker
# con el repo montado en solo lectura); dbt lee la misma variable en profiles.yml y _sources.yml.
DATA = Path(os.getenv("DESGUACE_DATA_DIR") or ROOT / "data")
RAW = DATA / "raw"
LANDING = DATA / "landing"          # JSON tal cual llega de la fuente
QUARANTINE = DATA / "quarantine"
SAMPLE = ROOT / "data" / "sample"   # la muestra versionada siempre está en el repo
CONFIG = ROOT / "config" / "supuestos.yml"
DBT_DIR = ROOT / "dbt_desguace"


def load_config() -> dict:
    with open(CONFIG, encoding="utf-8") as f:
        return yaml.safe_load(f)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "level": record.levelname,
            "step": getattr(record, "step", record.name),
            "msg": record.getMessage(),
        }
        payload.update(getattr(record, "extra_fields", {}))
        return json.dumps(payload, ensure_ascii=False)


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    # Consolas Windows en cp1252: el JSON con ensure_ascii=False puede traer caracteres
    # fuera de esa página de códigos. Forzar UTF-8 evita UnicodeEncodeError al redirigir.
    if hasattr(sys.stdout, "reconfigure") and (sys.stdout.encoding or "").lower() != "utf-8":
        sys.stdout.reconfigure(encoding="utf-8")
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def log(logger: logging.Logger, msg: str, level: int = logging.INFO, **fields) -> None:
    logger.log(level, msg, extra={"extra_fields": fields})


def limpiar_marca(valor):
    """Espejo de la macro dbt limpiar_marca: misma regla para el simulador y el warehouse."""
    if not isinstance(valor, str):
        return valor
    s = unicodedata.normalize("NFKD", valor.strip()).encode("ascii", "ignore").decode().upper()
    s = re.sub(r"\s*\(\d+\)$", "", s)       # PEUGEOT (104)
    s = re.sub(r"^-\d+-\s*", "", s)           # -044-FIAT
    s = re.sub(r"^[.\s]+|[.\s]+$", "", s)     # .RENAULT / VOLKSWAGEN.
    return re.sub(r"\s{2,}", " ", s).strip()


def write_partition(df, dataset: str, partition_key: str, partition_value: str, root: Path = RAW) -> Path:
    """Escritura idempotente: re-procesar una partición la reemplaza, nunca la duplica."""
    part_dir = root / dataset / f"{partition_key}={partition_value}"
    if part_dir.exists():
        shutil.rmtree(part_dir)
    part_dir.mkdir(parents=True, exist_ok=True)
    out = part_dir / "part-0.parquet"
    df.to_parquet(out, index=False)
    return out
