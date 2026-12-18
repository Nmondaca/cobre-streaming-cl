"""Destinos del pipeline: BigQuery (nube) o archivos JSONL (desarrollo local sin GCP)."""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import ClassVar

import apache_beam as beam
from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery


class EscribirBigQuery(beam.PTransform):
    """Streaming inserts: latencia de segundos y sin Java (la Storage Write API de Python usa un
    expansion service en Java). Las tablas las crea Terraform; aquí no se crean.

    Beam asigna un insertId a cada fila, así que los reintentos de un mismo lote no se duplican
    (best-effort). Las vistas v_* deduplican por event_id / alerta_id por si acaso.
    """

    def __init__(self, tabla: str):
        super().__init__()
        self.tabla = tabla

    def expand(self, filas):
        return filas | WriteToBigQuery(
            self.tabla,
            method=WriteToBigQuery.Method.STREAMING_INSERTS,
            create_disposition=BigQueryDisposition.CREATE_NEVER,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            insert_retry_strategy="RETRY_ON_TRANSIENT_ERROR",
            ignore_unknown_columns=False,
        )


class _AnexarJsonl(beam.DoFn):
    """Solo para desarrollo: agrega filas a un archivo local. No es idempotente ni distribuido."""

    _candados: ClassVar[dict[str, threading.Lock]] = {}

    def __init__(self, ruta: str):
        self.ruta = ruta

    def setup(self):
        Path(self.ruta).parent.mkdir(parents=True, exist_ok=True)
        self._candado = self._candados.setdefault(self.ruta, threading.Lock())

    def process(self, fila):
        with self._candado, open(self.ruta, "a", encoding="utf-8") as f:
            f.write(json.dumps(fila, ensure_ascii=False) + "\n")


class EscribirLocal(beam.PTransform):
    def __init__(self, directorio: str, tabla: str):
        super().__init__()
        self.ruta = str(Path(directorio) / f"{tabla}.jsonl")

    def expand(self, filas):
        return filas | beam.ParDo(_AnexarJsonl(self.ruta))


def escribir(filas, nombre: str, opciones) -> None:
    """Envía `filas` a la tabla `nombre` según --salida."""
    if opciones.salida == "bigquery":
        tabla = f"{opciones.proyecto_bq}:{opciones.dataset}.{nombre}"
        filas | f"BQ_{nombre}" >> EscribirBigQuery(tabla)
    else:
        filas | f"Local_{nombre}" >> EscribirLocal(opciones.directorio_salida, nombre)
