"""Genera los seeds de dbt desde simulator/equipos.yaml, para que haya una sola fuente de verdad.

python -m scripts.generar_seeds
"""

from __future__ import annotations

import csv
from pathlib import Path

from comun.catalogo import cargar_catalogo

SEEDS = Path(__file__).resolve().parent.parent / "dbt" / "seeds"


def _escribir(nombre: str, filas: list[dict]) -> None:
    with open(SEEDS / f"{nombre}.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(filas[0]))
        w.writeheader()
        w.writerows(filas)


def main() -> None:
    c = cargar_catalogo()
    SEEDS.mkdir(parents=True, exist_ok=True)
    _escribir(
        "equipos",
        [
            {
                "equipo_id": e.equipo_id,
                "tipo_equipo": e.tipo_equipo,
                "area": e.area,
                "capacidad_tph": e.capacidad_tph,
                "es_equipo_produccion": e.equipo_id == c.equipo_produccion,
            }
            for e in c.equipos
        ],
    )
    _escribir(
        "rangos_sensor",
        [
            {
                "equipo_id": e.equipo_id,
                "sensor": s,
                "unidad": r.unidad,
                "media": r.media,
                "min_normal": r.min_normal,
                "max_normal": r.max_normal,
            }
            for e in c.equipos
            for s, r in e.sensores.items()
        ],
    )
    _escribir(
        "parametros_faena",
        [
            {
                "faena": c.faena,
                "ley_media_cu_pct": c.ley_media_cu_pct,
                "recuperacion_pct": c.recuperacion_pct,
                "equipo_produccion": c.equipo_produccion,
            }
        ],
    )
    print(f"Seeds escritos en {SEEDS}")


if __name__ == "__main__":
    main()
