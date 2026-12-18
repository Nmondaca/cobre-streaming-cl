"""Destinos de los mensajes del simulador: salida estándar, archivo JSONL o Pub/Sub."""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Protocol

from google.cloud import pubsub_v1

from simulator.generador import Mensaje

log = logging.getLogger(__name__)


class Publicador(Protocol):
    def publicar(self, mensajes: list[Mensaje]) -> None: ...
    def cerrar(self) -> None: ...


def sobre_jsonl(m: Mensaje) -> str:
    """Una línea JSONL con el mismo contenido que tendría el mensaje de Pub/Sub."""
    return json.dumps(
        {"data": m.data.decode("utf-8", errors="replace"), "attributes": m.atributos},
        ensure_ascii=False,
    )


class PublicadorStdout:
    def publicar(self, mensajes: list[Mensaje]) -> None:
        for m in mensajes:
            sys.stdout.write(sobre_jsonl(m) + "\n")
        sys.stdout.flush()

    def cerrar(self) -> None:
        pass


class PublicadorArchivo:
    def __init__(self, ruta: str | Path):
        Path(ruta).parent.mkdir(parents=True, exist_ok=True)
        self._f = open(ruta, "w", encoding="utf-8")  # noqa: SIM115

    def publicar(self, mensajes: list[Mensaje]) -> None:
        for m in mensajes:
            self._f.write(sobre_jsonl(m) + "\n")

    def cerrar(self) -> None:
        self._f.close()


class PublicadorPubSub:
    """Publica en un tópico. Si existe PUBSUB_EMULATOR_HOST, el cliente usa el emulador."""

    def __init__(self, proyecto: str, topico: str):
        self._cliente = pubsub_v1.PublisherClient(
            batch_settings=pubsub_v1.types.BatchSettings(max_messages=500, max_latency=0.05)
        )
        self._topico = self._cliente.topic_path(proyecto, topico)
        self._pendientes = []

    def publicar(self, mensajes: list[Mensaje]) -> None:
        for m in mensajes:
            self._pendientes.append(self._cliente.publish(self._topico, m.data, **m.atributos))
        # Se espera la confirmación de lo publicado para no acumular futuros sin límite.
        if len(self._pendientes) > 1000:
            self._esperar()

    def _esperar(self) -> None:
        for f in self._pendientes:
            try:
                f.result(timeout=60)
            except Exception:
                log.exception("No se pudo publicar un mensaje")
        self._pendientes.clear()

    def cerrar(self) -> None:
        self._esperar()
