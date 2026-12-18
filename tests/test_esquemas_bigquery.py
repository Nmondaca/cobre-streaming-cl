"""Las filas que produce el pipeline calzan con los esquemas de BigQuery que crea Terraform.

Con CREATE_NEVER y ignore_unknown_columns=False, una columna de más o de menos hace fallar los
streaming inserts en la nube; este test lo detecta en local.
"""

from __future__ import annotations

import json
from pathlib import Path

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.testing.test_pipeline import TestPipeline as PipelineDePrueba
from apache_beam.testing.util import assert_that

from pipeline.streaming_pipeline import OpcionesMineria, construir
from tests.utilidades import evento, sobre

ESQUEMAS = Path(__file__).resolve().parent.parent / "terraform" / "esquemas"


def _columnas(tabla: str) -> tuple[set[str], set[str]]:
    campos = json.loads((ESQUEMAS / f"{tabla}.json").read_text(encoding="utf-8"))
    return {c["name"] for c in campos}, {c["name"] for c in campos if c["mode"] == "REQUIRED"}


def _verificar(tabla: str):
    todas, obligatorias = _columnas(tabla)

    def _check(filas):
        assert filas, f"{tabla}: sin filas"
        for f in filas:
            assert set(f) == todas, f"{tabla}: {set(f) ^ todas}"
            nulas = {k for k in obligatorias if f[k] is None}
            assert not nulas, f"{tabla}: REQUIRED nulas {nulas}"

    return _check


def test_filas_calzan_con_los_esquemas():
    sobres = [sobre(evento(f"evento-{i:04d}", i * 5, valor=3.2)) for i in range(40)]
    sobres.append(sobre(evento("evento-9999", 205, valor=50.0)))  # sobre el máximo: alerta
    sobres.append((b"no es json", {}))
    opciones = PipelineOptions(["--fuente", "archivo"])
    with PipelineDePrueba(options=opciones) as p:
        salidas = construir(p, opciones.view_as(OpcionesMineria), sobres=p | beam.Create(sobres))
        for tabla, filas in salidas.items():
            assert_that(filas, _verificar(tabla), label=f"Esquema_{tabla}")
