"""Crea tópicos y suscripciones en el emulador de Pub/Sub (en la nube los crea Terraform).

    PUBSUB_EMULATOR_HOST=localhost:8085 python -m scripts.emulador_setup --proyecto mineria-local

Es idempotente: si un recurso ya existe, lo deja como está. Espera a que el emulador responda.
"""

from __future__ import annotations

import argparse
import logging
import os
import time

from google.api_core.exceptions import AlreadyExists
from google.cloud import pubsub_v1

log = logging.getLogger("emulador_setup")

TOPICOS = ("sensores", "alertas")
SUSCRIPCIONES = {
    "sensores-pipeline": "sensores",
    "alertas-notificador": "alertas",
}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--proyecto", default=os.environ.get("GCP_PROJECT_ID", "mineria-local"))
    p.add_argument("--intentos", type=int, default=30)
    args = p.parse_args()
    if not os.environ.get("PUBSUB_EMULATOR_HOST"):
        raise SystemExit(
            "PUBSUB_EMULATOR_HOST no está definido: este script es solo para el emulador"
        )

    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()
    for intento in range(args.intentos):
        try:
            list(publisher.list_topics(request={"project": f"projects/{args.proyecto}"}))
            break
        except Exception:
            log.info("Esperando al emulador (%d/%d)...", intento + 1, args.intentos)
            time.sleep(1)
    else:
        raise SystemExit("El emulador no respondió")

    for t in TOPICOS:
        try:
            publisher.create_topic(name=publisher.topic_path(args.proyecto, t))
            log.info("Tópico creado: %s", t)
        except AlreadyExists:
            log.info("Tópico ya existía: %s", t)
    for s, t in SUSCRIPCIONES.items():
        try:
            subscriber.create_subscription(
                name=subscriber.subscription_path(args.proyecto, s),
                topic=publisher.topic_path(args.proyecto, t),
                ack_deadline_seconds=60,
            )
            log.info("Suscripción creada: %s -> %s", s, t)
        except AlreadyExists:
            log.info("Suscripción ya existía: %s", s)
    subscriber.close()


if __name__ == "__main__":
    main()
