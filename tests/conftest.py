import sys
from pathlib import Path

# Los módulos de ingesta se importan como en pipeline.py (carpeta ingest/ en el path)
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingest"))
