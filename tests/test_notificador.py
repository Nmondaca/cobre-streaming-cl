"""Filtro y formato del notificador de alertas."""

from __future__ import annotations

import json

from notifier.main import Notificador, formatear

ALERTA = {
    "equipo_id": "MOLINO-02",
    "sensor": "vibracion",
    "valor": 8.4,
    "regla": "umbral",
    "severidad": "media",
    "zscore": None,
    "limite": 7.1,
    "ts": "2026-11-03T14:22:05.120Z",
}


def test_silencia_repeticiones_del_mismo_equipo_y_sensor():
    n = Notificador(None, "media", silencio_s=300)
    assert n.debe_notificar(ALERTA, ahora=0)
    assert not n.debe_notificar(ALERTA, ahora=100)
    assert n.debe_notificar({**ALERTA, "sensor": "temperatura"}, ahora=100)
    assert n.debe_notificar(ALERTA, ahora=301)


def test_severidad_minima():
    n = Notificador(None, "alta", silencio_s=0)
    assert not n.debe_notificar(ALERTA, ahora=0)
    assert n.debe_notificar({**ALERTA, "severidad": "alta"}, ahora=0)


class _Mensaje:
    def __init__(self, data: bytes):
        self.data = data
        self.resultado: str | None = None

    def ack(self):
        self.resultado = "ack"

    def nack(self):
        self.resultado = "nack"


def test_envio_fallido_no_deja_silencio_registrado():
    """Si Slack falla, el reintento del mensaje debe notificarse y no silenciarse."""
    n = Notificador(None, "media", silencio_s=300)
    enviados: list[str] = []

    def falla(_texto):
        raise OSError("Slack no responde")

    n.enviar = falla
    m = _Mensaje(json.dumps(ALERTA).encode())
    n(m)
    assert m.resultado == "nack"

    n.enviar = enviados.append
    reintento = _Mensaje(json.dumps(ALERTA).encode())
    n(reintento)
    assert reintento.resultado == "ack"
    assert len(enviados) == 1


def test_mensaje_ilegible_se_descarta_sin_reintentos():
    n = Notificador(None, "media", silencio_s=300)
    m = _Mensaje(b"esto no es json")
    n(m)
    assert m.resultado == "ack"


def test_formato():
    texto = formatear(ALERTA)
    assert "*MOLINO-02*" in texto
    assert "límite 7.1" in texto
