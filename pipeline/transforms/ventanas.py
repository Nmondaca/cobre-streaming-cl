"""Deduplicación por event_id y agregación en ventanas fijas por equipo y sensor."""

from __future__ import annotations

import time
import zlib
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.coders import PickleCoder
from apache_beam.transforms import trigger
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec
from apache_beam.utils.timestamp import Duration
from apache_beam.utils.windowed_value import PaneInfoTiming

from comun.evento import a_iso

MOMENTOS = {
    PaneInfoTiming.EARLY: "EARLY",
    PaneInfoTiming.ON_TIME: "ON_TIME",
    PaneInfoTiming.LATE: "LATE",
    PaneInfoTiming.UNKNOWN: "UNKNOWN",
}
PODAR_CADA = 200  # cada cuántas inserciones se borran del estado los event_id vencidos


class _DedupPorBalde(beam.DoFn):
    """Recuerda los event_id vistos en un balde, con la hora (de procesamiento) en que llegaron."""

    VISTOS = ReadModifyWriteStateSpec("vistos", PickleCoder())

    def __init__(self, duracion_s: float):
        self.duracion_s = duracion_s

    def process(self, elemento, vistos=beam.DoFn.StateParam(VISTOS)):
        _, fila = elemento
        ahora = time.time()
        estado = vistos.read() or {"ids": {}, "inserciones": 0}
        ids = estado["ids"]
        if fila["event_id"] in ids and ahora - ids[fila["event_id"]] < self.duracion_s:
            return
        ids[fila["event_id"]] = ahora
        estado["inserciones"] += 1
        if estado["inserciones"] % PODAR_CADA == 0:
            estado["ids"] = {k: t for k, t in ids.items() if ahora - t < self.duracion_s}
        vistos.write(estado)
        yield fila


class Deduplicar(beam.PTransform):
    """Deja pasar la primera copia de cada event_id.

    Cada event_id se recuerda `duracion_s` segundos de tiempo de procesamiento: los duplicados de
    una entrega at-least-once llegan pocos segundos después del original, sin importar cuán
    atrasado venga el evento. Con tiempo de evento, en cambio, un evento muy tardío expiraría al
    llegar y su duplicado pasaría.

    El estado se reparte en `baldes` claves fijas (crc32 del event_id) en vez de una clave por
    evento: con una clave y un timer por event_id (DeduplicatePerKey de Beam) el DirectRunner se
    atrasaba minutos con solo 5 eventos/s. Los ids vencidos se podan sin timers.

    Límite: un reenvío que llegue más de `duracion_s` después del original se trata como evento
    nuevo; la vista v_raw_eventos de BigQuery lo deduplica por event_id.
    """

    def __init__(self, duracion_s: int = 600, baldes: int = 64):
        super().__init__()
        self.duracion_s = duracion_s
        self.baldes = baldes

    def expand(self, filas):
        baldes = self.baldes
        return (
            filas
            | "PorBalde"
            >> beam.Map(
                lambda f: (zlib.crc32(f["event_id"].encode()) % baldes, f)
            ).with_output_types(tuple[int, dict])
            | "Dedup" >> beam.ParDo(_DedupPorBalde(self.duracion_s))
        )


class Estadisticas(beam.CombineFn):
    """n, suma, mínimo y máximo: se combinan entre paneles, a diferencia del promedio."""

    def create_accumulator(self):
        return (0, 0.0, float("inf"), float("-inf"))

    def add_input(self, acc, valor):
        n, suma, mn, mx = acc
        return n + 1, suma + valor, min(mn, valor), max(mx, valor)

    def merge_accumulators(self, accs):
        n, suma, mn, mx = self.create_accumulator()
        for a in accs:
            n, suma, mn, mx = n + a[0], suma + a[1], min(mn, a[2]), max(mx, a[3])
        return n, suma, mn, mx

    def extract_output(self, acc):
        return acc


class FilaAgregada(beam.DoFn):
    def process(
        self,
        elemento,
        ventana=beam.DoFn.WindowParam,
        panel=beam.DoFn.PaneInfoParam,
    ):
        (equipo_id, sensor), (n, suma, mn, mx) = elemento
        momento = MOMENTOS.get(panel.timing, "UNKNOWN")
        yield {
            "ventana_inicio": a_iso(ventana.start.to_utc_datetime().replace(tzinfo=UTC)),
            "ventana_fin": a_iso(ventana.end.to_utc_datetime().replace(tzinfo=UTC)),
            "equipo_id": equipo_id,
            "sensor": sensor,
            "n_eventos": n,
            "suma": suma,
            "promedio": suma / n,
            "minimo": mn,
            "maximo": mx,
            "n_tardios": n if momento == "LATE" else 0,
            "momento_panel": momento,
            "indice_panel": panel.index,
            "ts_emision": a_iso(datetime.now(UTC)),
        }


class AgregarPorVentana(beam.PTransform):
    """Ventanas fijas en tiempo de evento, con tolerancia a datos tardíos.

    - El panel ON_TIME se emite cuando el watermark pasa el fin de la ventana.
    - Cada evento que llega después, pero dentro de `tolerancia_s`, emite un panel LATE solo con
      los eventos nuevos (modo DISCARDING). La vista de BigQuery suma los paneles.
    - Lo que llega después de la tolerancia se descarta del agregado (sigue en raw_eventos).
    """

    def __init__(self, ventana_s: int = 60, tolerancia_s: int = 300):
        super().__init__()
        self.ventana_s = ventana_s
        self.tolerancia_s = tolerancia_s

    def expand(self, filas):
        return (
            filas
            | "ClaveEquipoSensor" >> beam.Map(lambda f: ((f["equipo_id"], f["sensor"]), f["valor"]))
            | "VentanaFija"
            >> beam.WindowInto(
                beam.window.FixedWindows(self.ventana_s),
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
                accumulation_mode=trigger.AccumulationMode.DISCARDING,
                allowed_lateness=Duration(self.tolerancia_s),
            )
            | "Estadisticas" >> beam.CombinePerKey(Estadisticas())
            | "AFila" >> beam.ParDo(FilaAgregada())
        )
