"""Pipeline de streaming de sensores mineros (Apache Beam).

    Pub/Sub o archivo ─► parseo y validación ─┬─► eventos_invalidos (dead-letter)
                                              └─► dedup por event_id ─┬─► raw_eventos
                                                                       ├─► ventanas 1 min ─► agg_sensores_1min
                                                                       └─► anomalías ─► alertas (+ Pub/Sub)

Local, con el emulador de Pub/Sub y salida a archivos:
    PUBSUB_EMULATOR_HOST=localhost:8085 python -m pipeline.streaming_pipeline \
        --fuente pubsub --suscripcion projects/mineria-local/subscriptions/sensores-pipeline \
        --salida local --streaming

Batch sobre un archivo del simulador (útil para medir la detección):
    python -m pipeline.streaming_pipeline --fuente archivo --archivo_entrada data/eventos.jsonl \
        --salida local --directorio_salida data/salida

En Dataflow: ver scripts/dataflow_demo.ps1.
"""  # noqa: E501

from __future__ import annotations

import json
import logging

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from comun.catalogo import RUTA_CATALOGO, cargar_catalogo
from pipeline.transforms.anomalias import Detectar
from pipeline.transforms.parseo import (
    TAG_INVALIDOS,
    AsignarTiempoDeEvento,
    ParsearEvento,
    sobre_desde_jsonl,
    sobre_desde_pubsub,
)
from pipeline.transforms.salidas import escribir
from pipeline.transforms.ventanas import AgregarPorVentana, Deduplicar


class OpcionesMineria(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--fuente", choices=["pubsub", "archivo"], default="pubsub")
        parser.add_argument("--suscripcion", help="projects/<p>/subscriptions/<s>")
        parser.add_argument("--archivo_entrada", default="data/eventos.jsonl")
        parser.add_argument("--salida", choices=["bigquery", "local"], default="local")
        parser.add_argument("--proyecto_bq", help="Proyecto de BigQuery (por defecto --project)")
        parser.add_argument("--dataset", default="mineria")
        parser.add_argument("--directorio_salida", default="data/salida")
        parser.add_argument("--topico_alertas", help="projects/<p>/topics/<t> (opcional)")
        parser.add_argument("--catalogo", default=str(RUTA_CATALOGO))
        parser.add_argument("--ventana_s", type=int, default=60)
        parser.add_argument("--tolerancia_s", type=int, default=300)
        parser.add_argument("--dedup_s", type=int, default=600)
        parser.add_argument("--umbral_z", type=float, default=5.0)


def construir(p: beam.Pipeline, opciones: OpcionesMineria, sobres=None):
    """Arma el grafo. `sobres` permite inyectar (data, atributos) en los tests."""
    catalogo = cargar_catalogo(opciones.catalogo)

    if sobres is None:
        if opciones.fuente == "pubsub":
            sobres = (
                p
                | "LeerPubSub"
                >> beam.io.ReadFromPubSub(
                    subscription=opciones.suscripcion,
                    with_attributes=True,
                    timestamp_attribute="ts_evento",
                )
                | "Sobre" >> beam.Map(sobre_desde_pubsub)
            )
        else:
            sobres = (
                p
                | "LeerArchivo" >> beam.io.ReadFromText(opciones.archivo_entrada)
                | "Sobre" >> beam.Map(sobre_desde_jsonl)
            )

    parseados = sobres | "Parsear" >> beam.ParDo(ParsearEvento()).with_outputs(
        TAG_INVALIDOS, main="validos"
    )
    validos = parseados.validos
    if opciones.fuente == "archivo":
        validos = validos | "TiempoDeEvento" >> beam.ParDo(AsignarTiempoDeEvento())

    unicos = validos | "Deduplicar" >> Deduplicar(opciones.dedup_s)
    agregados = unicos | "Ventanas" >> AgregarPorVentana(opciones.ventana_s, opciones.tolerancia_s)
    alertas = unicos | "Anomalias" >> Detectar(catalogo, opciones.umbral_z)

    return {
        "raw_eventos": unicos,
        "agg_sensores_1min": agregados,
        "alertas": alertas,
        "eventos_invalidos": parseados[TAG_INVALIDOS],
    }


def run(argv=None) -> None:
    opciones = PipelineOptions(argv, save_main_session=False)
    mineria = opciones.view_as(OpcionesMineria)
    if mineria.fuente == "pubsub":
        opciones.view_as(StandardOptions).streaming = True
        if not mineria.suscripcion:
            raise SystemExit("--suscripcion es obligatoria con --fuente pubsub")
    if mineria.salida == "bigquery" and not mineria.proyecto_bq:
        mineria.proyecto_bq = opciones.get_all_options().get("project")
        if not mineria.proyecto_bq:
            # Sin esto la tabla quedaría como "None:mineria.x" y el job fallaría ya lanzado.
            raise SystemExit("--salida bigquery requiere --proyecto_bq o --project")

    p = beam.Pipeline(options=opciones)
    salidas = construir(p, mineria)
    for nombre, filas in salidas.items():
        escribir(filas, nombre, mineria)
    if mineria.topico_alertas:
        (
            salidas["alertas"]
            | "AlertaAJson" >> beam.Map(lambda a: json.dumps(a).encode("utf-8"))
            | "PublicarAlertas" >> beam.io.WriteToPubSub(mineria.topico_alertas)
        )
    resultado = p.run()
    # En Dataflow el job queda corriendo en la nube: se lanza y se vuelve (detenerlo con drain).
    if "Dataflow" not in str(opciones.view_as(StandardOptions).runner):
        resultado.wait_until_finish()


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
