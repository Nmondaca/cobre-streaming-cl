"""Lectura, parseo y validación de los mensajes; los inválidos salen por una dead-letter queue."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.utils.timestamp import Timestamp
from pydantic import ValidationError

from comun.evento import Evento, a_iso

TAG_INVALIDOS = "invalidos"

# Atributos que pone el simulador para medir la detección; el pipeline solo los guarda en
# raw_eventos y nunca los usa para decidir nada.
ATRIBUTOS_EVALUACION = {
    "anomalia_inyectada": "etiqueta_anomalia",
    "anomalia_id": "anomalia_id",
    "entrega": "entrega_simulada",
}


def sobre_desde_jsonl(linea: str) -> tuple[bytes, dict[str, str]]:
    """Convierte una línea del archivo del simulador en (data, atributos), como un PubsubMessage."""
    sobre = json.loads(linea)
    return sobre["data"].encode("utf-8"), sobre.get("attributes") or {}


def sobre_desde_pubsub(mensaje) -> tuple[bytes, dict[str, str]]:
    return mensaje.data, dict(mensaje.attributes or {})


class ParsearEvento(beam.DoFn):
    """(data, atributos) → fila de raw_eventos. Lo que no valida sale por TAG_INVALIDOS."""

    def process(self, sobre: tuple[bytes, dict[str, str]]):
        data, atributos = sobre
        ahora = a_iso(datetime.now(UTC))
        try:
            evento = Evento.model_validate_json(data)
        except ValidationError as e:
            yield beam.pvalue.TaggedOutput(
                TAG_INVALIDOS,
                {
                    "payload": data.decode("utf-8", errors="replace")[:10_000],
                    "atributos": json.dumps(atributos, ensure_ascii=False),
                    "error": _resumir(e),
                    "ts_ingesta": ahora,
                },
            )
            return
        fila = {
            "event_id": evento.event_id,
            "equipo_id": evento.equipo_id,
            "tipo_equipo": evento.tipo_equipo,
            "sensor": evento.sensor,
            "valor": evento.valor,
            "unidad": evento.unidad,
            "ts_evento": a_iso(evento.ts_evento),
            "ts_envio": a_iso(evento.ts_envio),
            "ts_ingesta": ahora,
        }
        for atributo, columna in ATRIBUTOS_EVALUACION.items():
            fila[columna] = atributos.get(atributo)
        yield fila


def _resumir(e: ValidationError) -> str:
    partes = []
    for err in e.errors()[:5]:
        campo = ".".join(str(x) for x in err["loc"]) or "<json>"
        partes.append(f"{campo}: {err['msg']}")
    return "; ".join(partes)


def ts_evento_beam(fila: dict) -> Timestamp:
    return Timestamp.from_rfc3339(fila["ts_evento"])


class AsignarTiempoDeEvento(beam.DoFn):
    """Para fuentes sin timestamp propio (archivo): el tiempo del elemento pasa a ser ts_evento."""

    def process(self, fila: dict):
        yield beam.window.TimestampedValue(fila, ts_evento_beam(fila))
