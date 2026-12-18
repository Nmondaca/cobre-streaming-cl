"""Detección de anomalías por equipo y sensor: umbral fijo y z-score móvil (EWMA).

Se ejecuta como un DoFn con estado por clave (equipo_id, sensor). El estado guarda la media y la
varianza exponencialmente ponderadas de la señal y la hora de la última alerta, para no repetir
la misma alerta en cada lectura de un episodio.

Reglas, en orden de prioridad:
1. umbral: valor > max_normal del catálogo. Severidad alta si supera el máximo en más de 15 %.
2. zscore: (valor − media) / desviación > umbral_z, una vez que la clave tiene `calentamiento`
   lecturas. Solo hacia arriba: las fallas que interesan son sobretemperatura, sobrevibración y
   sobrecorriente.

Las lecturas bajo min_normal se interpretan como equipo detenido: no generan alertas ni
actualizan la media, para que el reinicio no parezca un salto anómalo. La disponibilidad se
calcula aparte, en dbt.

El estado se procesa en orden de llegada y no de ts_evento; con atrasos de pocos minutos y una
media que cambia lento, la diferencia es despreciable y se documenta en el README.
"""

from __future__ import annotations

import hashlib
import math
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.coders import PickleCoder
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec
from apache_beam.utils.timestamp import Timestamp

from comun.catalogo import Catalogo
from comun.evento import a_iso


def limites_desde_catalogo(catalogo: Catalogo) -> dict[tuple[str, str], tuple[float, float]]:
    return {
        (e.equipo_id, s): (r.min_normal, r.max_normal)
        for e in catalogo.equipos
        for s, r in e.sensores.items()
    }


class Detector:
    """Lógica de las reglas para una clave (equipo_id, sensor), sin dependencias de Beam.

    `evaluar` recibe el estado anterior (o None) y la fila, y devuelve (estado nuevo, alerta o
    None). El DoFn la usa con su estado; scripts/evaluar_deteccion.py, para medir la detección.
    """

    def __init__(
        self,
        limites: dict[tuple[str, str], tuple[float, float]],
        umbral_z: float = 5.0,
        alfa: float = 0.02,
        calentamiento: int = 30,
        enfriamiento_s: float = 60.0,
    ):
        self.limites = limites
        self.umbral_z = umbral_z
        self.alfa = alfa
        self.calentamiento = calentamiento
        self.enfriamiento_s = enfriamiento_s

    def evaluar(self, st: dict | None, fila: dict) -> tuple[dict, dict | None]:
        st = dict(st) if st else {"n": 0, "media": 0.0, "var": 0.0, "ultima_alerta": None}
        equipo_id, sensor, valor = fila["equipo_id"], fila["sensor"], fila["valor"]
        minimo, maximo = self.limites.get((equipo_id, sensor), (-math.inf, math.inf))

        if valor < minimo:  # equipo detenido
            return st, None

        sd = math.sqrt(st["var"])
        z = (valor - st["media"]) / sd if st["n"] >= self.calentamiento and sd > 0 else None

        regla = severidad = None
        if valor > maximo:
            regla = "umbral"
            severidad = "alta" if valor > maximo * 1.15 else "media"
        elif z is not None and z > self.umbral_z:
            regla, severidad = "zscore", "media" if z < 2 * self.umbral_z else "alta"

        # La lectura anómala entra recortada a ±umbral_z σ (estimador robusto).
        x = valor
        if z is not None and abs(z) > self.umbral_z:
            x = st["media"] + math.copysign(self.umbral_z * sd, z)
        self._actualizar(st, x)

        if not regla:
            return st, None
        ts = Timestamp.from_rfc3339(fila["ts_evento"]).micros / 1e6
        ultima = st["ultima_alerta"]
        if ultima is not None and abs(ts - ultima) < self.enfriamiento_s:
            return st, None
        st["ultima_alerta"] = ts
        alerta = {
            "alerta_id": hashlib.sha1(
                f"{fila['event_id']}|{regla}".encode(), usedforsecurity=False
            ).hexdigest()[:20],
            "ts": fila["ts_evento"],
            "ts_deteccion": a_iso(datetime.now(UTC)),
            "equipo_id": equipo_id,
            "sensor": sensor,
            "valor": valor,
            "regla": regla,
            "severidad": severidad,
            "zscore": round(z, 3) if z is not None else None,
            "limite": maximo if regla == "umbral" else None,
            "event_id": fila["event_id"],
        }
        return st, alerta

    def _actualizar(self, st: dict, x: float) -> None:
        st["n"] += 1
        if st["n"] == 1:
            st["media"], st["var"] = x, 0.0
            return
        # Al principio el peso es 1/n (media simple) para que el calentamiento converja rápido.
        a = max(self.alfa, 1.0 / st["n"])
        delta = x - st["media"]
        st["media"] += a * delta
        st["var"] = (1 - a) * (st["var"] + a * delta * delta)


class DetectarAnomalias(beam.DoFn):
    ESTADO = ReadModifyWriteStateSpec("estadisticas", PickleCoder())

    def __init__(self, detector: Detector):
        self.detector = detector

    def process(self, elemento, estado=beam.DoFn.StateParam(ESTADO)):
        _, fila = elemento
        st, alerta = self.detector.evaluar(estado.read(), fila)
        estado.write(st)
        if alerta:
            yield alerta


class Detectar(beam.PTransform):
    def __init__(self, catalogo: Catalogo, umbral_z: float = 5.0, **kwargs):
        super().__init__()
        self.detector = Detector(limites_desde_catalogo(catalogo), umbral_z, **kwargs)

    def expand(self, filas):
        return (
            filas
            | "ClaveEquipoSensor"
            >> beam.Map(lambda f: ((f["equipo_id"], f["sensor"]), f)).with_output_types(
                tuple[tuple[str, str], dict]
            )
            | "ReglasAnomalia" >> beam.ParDo(DetectarAnomalias(self.detector))
        )
