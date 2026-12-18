"""Pruebas del pipeline completo en modo streaming con TestStream.

Controlan el watermark a mano para mostrar los casos que importan en streaming:
- un duplicado se cuenta una sola vez;
- un evento tardío dentro de la tolerancia entra en su ventana (panel LATE);
- un evento que llega después de la tolerancia queda fuera del agregado, pero sí en raw_eventos;
- un mensaje inválido va a la dead-letter queue y no detiene el pipeline.
"""

from __future__ import annotations

from contextlib import contextmanager

import apache_beam as beam
import pytest
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_pipeline import TestPipeline as PipelineDePrueba
from apache_beam.testing.test_stream import TestStream as FlujoDePrueba
from apache_beam.testing.util import assert_that, equal_to
from apache_beam.utils.timestamp import Timestamp

from pipeline.streaming_pipeline import OpcionesMineria, construir, run
from tests.utilidades import BASE, evento, iso, sobre

T0 = BASE.timestamp()  # 12:00:00, inicio de la ventana bajo prueba


def _ts(segundos: float) -> Timestamp:
    return Timestamp.of(T0 + segundos)


@contextmanager
def _correr(stream: FlujoDePrueba):
    """Arma el pipeline sobre `stream`; las aserciones se agregan dentro del with."""
    opciones = PipelineOptions(["--fuente", "pubsub", "--tolerancia_s", "300"])
    opciones.view_as(StandardOptions).streaming = True
    with PipelineDePrueba(options=opciones) as p:
        yield construir(p, opciones.view_as(OpcionesMineria), sobres=p | stream)


def _proyectar_agregado(fila: dict) -> tuple:
    return (
        fila["ventana_inicio"],
        fila["momento_panel"],
        fila["n_eventos"],
        fila["n_tardios"],
        fila["suma"],
        fila["minimo"],
        fila["maximo"],
    )


def _escenario() -> FlujoDePrueba:
    e1 = evento("evento-0001", 10, valor=1.0)
    e2 = evento("evento-0002", 20, valor=3.0)
    tardio = evento("evento-0003", 40, valor=5.0)
    muy_tardio = evento("evento-0004", 50, valor=100.0)
    otra_ventana = evento("evento-0005", 70, valor=2.0)
    invalido = (b'{"event_id": "roto', {"ts_evento": iso(15)})
    return (
        FlujoDePrueba()
        .advance_watermark_to(_ts(0))
        .add_elements(
            [
                beam.window.TimestampedValue(sobre(e1), _ts(10)),
                beam.window.TimestampedValue(sobre(e2), _ts(20)),
                beam.window.TimestampedValue(sobre(e1, entrega="duplicado"), _ts(10)),
                beam.window.TimestampedValue(invalido, _ts(15)),
                beam.window.TimestampedValue(sobre(otra_ventana), _ts(70)),
            ]
        )
        # El watermark pasa el fin de [12:00, 12:01): se emite el panel ON_TIME.
        .advance_watermark_to(_ts(90))
        # Llega tarde pero dentro de la tolerancia (fin de ventana + 300 s = 12:06).
        .add_elements([beam.window.TimestampedValue(sobre(tardio), _ts(40))])
        # El watermark pasa 12:06 + margen: la ventana [12:00, 12:01) se cierra para siempre.
        .advance_watermark_to(_ts(60 + 300 + 30))
        .add_elements([beam.window.TimestampedValue(sobre(muy_tardio), _ts(50))])
        .advance_watermark_to_infinity()
    )


def test_duplicado_se_cuenta_una_vez_y_tardio_entra_en_su_ventana():
    with _correr(_escenario()) as salidas:
        agregados = salidas["agg_sensores_1min"] | beam.Map(_proyectar_agregado)
        assert_that(
            agregados,
            equal_to(
                [
                    # e1 y e2 (el duplicado de e1 no suma).
                    (iso(0), "ON_TIME", 2, 0, 4.0, 1.0, 3.0),
                    # El tardío entra en su ventana como panel LATE, solo con lo nuevo.
                    (iso(0), "LATE", 1, 1, 5.0, 5.0, 5.0),
                    (iso(60), "ON_TIME", 1, 0, 2.0, 2.0, 2.0),
                    # El muy tardío (valor 100) no aparece: llegó después de la tolerancia.
                ]
            ),
            label="Agregados",
        )


def test_raw_guarda_todo_lo_valido_sin_duplicados():
    with _correr(_escenario()) as salidas:
        ids = salidas["raw_eventos"] | beam.Map(lambda f: f["event_id"])
        assert_that(
            ids,
            equal_to(["evento-0001", "evento-0002", "evento-0003", "evento-0004", "evento-0005"]),
            label="Raw",
        )


def test_invalido_va_a_la_dead_letter_queue():
    with _correr(_escenario()) as salidas:
        errores = salidas["eventos_invalidos"] | beam.Map(lambda f: f["error"].split(":")[0])
        assert_that(errores, equal_to(["<json>"]), label="DLQ")


def test_salida_bigquery_sin_proyecto_falla_antes_de_lanzar():
    with pytest.raises(SystemExit, match="proyecto"):
        run(["--fuente", "archivo", "--salida", "bigquery"])


def test_pubsub_sin_suscripcion_falla_antes_de_lanzar():
    with pytest.raises(SystemExit, match="suscripcion"):
        run(["--fuente", "pubsub"])
