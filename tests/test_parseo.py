"""Parseo y validación: lo válido se convierte en fila; lo inválido sale por la DLQ."""

from __future__ import annotations

import json

import apache_beam as beam
import pytest

from comun.evento import Evento
from pipeline.transforms.parseo import TAG_INVALIDOS, ParsearEvento, sobre_desde_jsonl
from simulator.generador import serializar
from tests.utilidades import evento, sobre


def _procesar(s):
    return list(ParsearEvento().process(s))


def test_evento_valido_produce_fila_con_atributos_de_evaluacion():
    s = sobre(
        evento("evento-0001", 0, valor=7.31),
        anomalia_inyectada="pico",
        anomalia_id="abc",
        entrega="tardio",
    )
    [fila] = _procesar(s)
    assert fila["event_id"] == "evento-0001"
    assert fila["valor"] == 7.31
    assert fila["ts_evento"] == "2026-11-03T12:00:00.000Z"
    assert fila["etiqueta_anomalia"] == "pico"
    assert fila["entrega_simulada"] == "tardio"


@pytest.mark.parametrize(
    "corrupcion", ["json_truncado", "valor_texto", "sin_equipo", "sensor_desconocido"]
)
def test_corrupciones_del_simulador_van_a_la_dlq(corrupcion):
    ev = Evento.model_validate(evento("evento-0001", 0))
    [salida] = _procesar((serializar(ev, corrupcion), {}))
    assert isinstance(salida, beam.pvalue.TaggedOutput)
    assert salida.tag == TAG_INVALIDOS
    assert salida.value["error"]


@pytest.mark.parametrize(
    "cambio",
    [
        {"valor": float("nan")},
        {"ts_evento": "2026-11-03T12:00:00"},  # sin zona horaria
        {"equipo_id": "molino 1"},
        {"campo_extra": 1},
    ],
)
def test_reglas_del_esquema(cambio):
    ev = evento("evento-0001", 0)
    ev.update(cambio)
    [salida] = _procesar((json.dumps(ev).encode(), {}))
    assert isinstance(salida, beam.pvalue.TaggedOutput)


def test_sobre_desde_jsonl():
    linea = json.dumps({"data": '{"a": 1}', "attributes": {"ts_evento": "x"}})
    assert sobre_desde_jsonl(linea) == (b'{"a": 1}', {"ts_evento": "x"})
