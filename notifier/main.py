"""Notificador: escucha el tópico de alertas y las reenvía a Slack (o al log si no hay webhook).

    PUBSUB_EMULATOR_HOST=localhost:8085 python -m notifier.main \
        --suscripcion projects/mineria-local/subscriptions/alertas-notificador

Con SLACK_WEBHOOK_URL definido publica en el canal del webhook. Solo notifica severidad >=
--severidad-minima, y agrupa por equipo y sensor para no inundar el canal.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
import urllib.request

from google.cloud import pubsub_v1

log = logging.getLogger("notificador")

ORDEN_SEVERIDAD = {"media": 1, "alta": 2}
EMOJI = {"media": ":warning:", "alta": ":rotating_light:"}


def formatear(alerta: dict) -> str:
    detalle = (
        f"límite {alerta['limite']}"
        if alerta["regla"] == "umbral"
        else f"z = {alerta.get('zscore')}"
    )
    return (
        f"{EMOJI.get(alerta['severidad'], '')} *{alerta['equipo_id']}* · {alerta['sensor']} = "
        f"{alerta['valor']} ({alerta['regla']}, {detalle}) · severidad {alerta['severidad']} · "
        f"{alerta['ts']}"
    )


class Notificador:
    def __init__(self, webhook: str | None, severidad_minima: str, silencio_s: float):
        self.webhook = webhook
        self.minimo = ORDEN_SEVERIDAD[severidad_minima]
        self.silencio_s = silencio_s
        self._ultimo: dict[tuple[str, str], float] = {}

    def debe_notificar(self, alerta: dict, ahora: float) -> bool:
        if ORDEN_SEVERIDAD.get(alerta.get("severidad"), 0) < self.minimo:
            return False
        clave = (alerta["equipo_id"], alerta["sensor"])
        if ahora - self._ultimo.get(clave, float("-inf")) < self.silencio_s:
            return False
        self._ultimo[clave] = ahora
        return True

    def enviar(self, texto: str) -> None:
        if not self.webhook:
            log.info("ALERTA %s", texto)
            return
        cuerpo = json.dumps({"text": texto}).encode("utf-8")
        req = urllib.request.Request(
            self.webhook, data=cuerpo, headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()

    def __call__(self, mensaje) -> None:
        try:
            alerta = json.loads(mensaje.data)
            if not isinstance(alerta, dict):
                raise TypeError("la alerta debe ser un objeto JSON")
        except (ValueError, TypeError):
            # Un mensaje que no es JSON nunca va a poder procesarse: reintentarlo solo lo deja
            # girando hasta que expire la retención. Se registra y se descarta.
            log.error("Mensaje de alerta ilegible, se descarta: %r", mensaje.data[:200])
            mensaje.ack()
            return
        clave = (alerta.get("equipo_id"), alerta.get("sensor"))
        anterior = self._ultimo.get(clave)
        try:
            if self.debe_notificar(alerta, time.monotonic()):
                self.enviar(formatear(alerta))
            mensaje.ack()
        except Exception:
            # Si el envío falló, el silencio no debe quedar registrado: si no, el reintento se
            # descartaría como repetición y la alerta se perdería.
            if anterior is None:
                self._ultimo.pop(clave, None)
            else:
                self._ultimo[clave] = anterior
            log.exception("No se pudo notificar; el mensaje se reintentará")
            mensaje.nack()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--suscripcion", default=os.environ.get("NOTIF_SUSCRIPCION"), required=False)
    p.add_argument(
        "--severidad-minima",
        choices=list(ORDEN_SEVERIDAD),
        default=os.environ.get("NOTIF_SEVERIDAD_MINIMA", "media"),
    )
    p.add_argument(
        "--silencio-s", type=float, default=float(os.environ.get("NOTIF_SILENCIO_S", "300"))
    )
    args = p.parse_args()
    if not args.suscripcion:
        raise SystemExit("Falta --suscripcion (o NOTIF_SUSCRIPCION)")

    notificador = Notificador(
        os.environ.get("SLACK_WEBHOOK_URL") or None, args.severidad_minima, args.silencio_s
    )
    destino = "a Slack" if notificador.webhook else "al log"
    log.info("Escuchando %s; las alertas van %s", args.suscripcion, destino)
    with pubsub_v1.SubscriberClient() as cliente:
        futuro = cliente.subscribe(args.suscripcion, callback=notificador)
        try:
            futuro.result()
        except KeyboardInterrupt:
            futuro.cancel()


if __name__ == "__main__":
    main()
