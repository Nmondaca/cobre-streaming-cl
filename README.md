# Sensores mineros en streaming: Pub/Sub, Apache Beam y BigQuery

Pipeline en tiempo casi real para una faena de cobre simulada: chancadores, molinos, correas y
bombas emiten lecturas de temperatura, vibración, corriente y flujo. El pipeline valida,
deduplica, agrega en ventanas de 1 minuto con tolerancia a datos tardíos y detecta anomalías por
equipo y sensor; las alertas llegan a Slack (o al log). En BigQuery, dbt cruza la producción y la
disponibilidad con el precio del cobre (proyecto P1).

Todo se puede ejecutar **en local y sin costo** con el emulador de Pub/Sub y el DirectRunner. La
infraestructura en GCP está escrita en Terraform pero **no se ha aplicado**.

**Stack:** Python 3.12 · uv · Apache Beam 2.77 · Pub/Sub · BigQuery · dbt 1.12 · Terraform ·
Docker Compose · GitHub Actions.

## Arquitectura

```mermaid
flowchart LR
    SIM["simulator/<br/>lecturas + episodios inyectados<br/>(tardíos, duplicados, inválidos)"] -->|Pub/Sub: sensores| PAR

    subgraph BEAM["pipeline/ (Apache Beam)"]
        PAR["Parseo y validación<br/>(pydantic)"] -->|válidos| DED["Dedup por event_id<br/>64 baldes, 10 min"]
        PAR -->|inválidos| DLQ[(eventos_invalidos)]
        DED --> VEN["Ventanas fijas 1 min<br/>allowed lateness 300 s"]
        DED --> ANO["Detector por equipo/sensor<br/>umbral + z-score EWMA"]
    end

    DED --> RAW[(raw_eventos)]
    VEN --> AGG[(agg_sensores_1min)]
    ANO --> ALE[(alertas)]
    ANO -->|Pub/Sub: alertas| NOT["notifier/<br/>Slack o log"]

    RAW & AGG & ALE --> DBT["dbt<br/>staging → marts"]
    P1[("P1: precio del cobre")] --> DBT
    DBT --> MARTS[("fct_produccion_diaria<br/>fct_disponibilidad_diaria<br/>dim_equipo")]
```

Las tablas son BigQuery en la nube o archivos JSONL en `data/salida/` en local (`--salida local`).

## Conceptos de streaming aplicados

| Problema | Solución | Dónde |
|---|---|---|
| Mensajes inválidos | Dead-letter queue: salen a `eventos_invalidos` con el error, sin detener el pipeline | `pipeline/transforms/parseo.py` |
| Entrega at-least-once (duplicados) | Dedup por `event_id` en tiempo de procesamiento, estado repartido en 64 claves fijas | `pipeline/transforms/ventanas.py` |
| Datos tardíos | Ventanas en tiempo de evento, panel ON_TIME al pasar el watermark y paneles LATE (modo DISCARDING) hasta 300 s después; las vistas `v_*` suman los paneles | `pipeline/transforms/ventanas.py`, `terraform/main.tf` |
| Datos muy tardíos | Quedan fuera del agregado pero sí en `raw_eventos` | idem |
| Alertas repetidas | Enfriamiento de 60 s por clave en el detector y silencio de 5 min por equipo/sensor en el notificador | `anomalias.py`, `notifier/main.py` |

## Detección de anomalías

Reglas por clave `(equipo_id, sensor)`, con estado en un DoFn:

1. **Umbral:** valor sobre el máximo normal del catálogo (`simulator/equipos.yaml`); severidad alta
   si lo supera en más de 15 %.
2. **Z-score móvil (EWMA):** media y varianza exponencialmente ponderadas (α = 0,02, 30 lecturas de
   calentamiento); alerta si z > 5. Las lecturas anómalas entran recortadas a ±5σ para que no
   contaminen la media.

Las lecturas bajo el mínimo normal se interpretan como equipo detenido y no generan alertas.

**Resultados** (`scripts/evaluar_deteccion.py`, 24 h simuladas, semilla 42, z = 5; 448 333 lecturas,
109 episodios de falla):

| Métrica | Valor |
|---|---|
| Episodios detectados | **97,2 %** (106 de 109) |
| Falsos positivos | **0,04 por hora** (1 en 24 h) |
| Precisión de las alertas | **99,3 %** (151 de 152) |
| Demora mediana: pico / escalón / deriva | 3,0 s / 2,7 s / 189 s |

```bash
uv run python -m scripts.evaluar_deteccion --horas 24 --semilla 42
```

## Cómo ejecutarlo en local

Requisitos: [uv](https://docs.astral.sh/uv/) y, para el flujo completo, Docker.

```bash
uv sync                                    # Python 3.12 + dependencias (dev y pipeline)
cp .env.example .env                       # opcional: nada es obligatorio en local
```

**Punta a punta con Docker Compose** (emulador de Pub/Sub → simulador → pipeline → notificador):

```bash
docker compose up --build                  # Ctrl+C para detener
docker compose logs -f pipeline
docker compose down
```

La salida queda en `data/salida/*.jsonl`. El pipeline usa `BundleBasedDirectRunner`: el
DirectRunner por defecto delega en Prism (un binario que se descarga), mientras que el runner
clásico de Python soporta Pub/Sub en streaming sin descargas.

**Batch sobre un archivo del simulador** (sin Docker):

```bash
uv run python -m simulator.main --modo rapido --duracion-min 60 --semilla 1 \
    --salida archivo --archivo data/eventos.jsonl --episodios data/episodios.jsonl
uv run python -m pipeline.streaming_pipeline --fuente archivo \
    --archivo_entrada data/eventos.jsonl --salida local --directorio_salida data/salida_batch
```

**En GCP** (no ejecutado aún): `terraform apply` en `terraform/` (Pub/Sub, BigQuery con vistas
`v_*`, bucket, cuenta de servicio con permisos mínimos) y luego `scripts/dataflow_demo.ps1`, que
lanza el job en Dataflow con 1 worker, deja correr el simulador y lo detiene con *drain* al
terminar (≈ USD 0,10–0,15 por hora).

## Pruebas y CI

```bash
uv run ruff check . && uv run ruff format --check .
uv run pytest                              # 35 pruebas, ~15 s
```

- `test_pipeline_streaming.py`: el pipeline completo con `TestStream`, controlando el watermark a
  mano: duplicado contado una vez, tardío en su ventana como panel LATE, muy tardío fuera del
  agregado, inválido a la DLQ; validación de opciones antes de lanzar.
- `test_evaluacion_deteccion.py`: regresión de calidad (3 h simuladas, ≥ 85 % detectado,
  ≤ 0,5 FP/h).
- `test_esquemas_bigquery.py`: las filas que produce el pipeline calzan con los esquemas JSON de
  Terraform.
- Simulador, detector, parseo y notificador (incluido el reintento cuando Slack falla).

GitHub Actions (`.github/workflows/ci.yml`) corre ruff, pytest, el chequeo de que los seeds de dbt
estén sincronizados con `simulator/equipos.yaml`, el build de la imagen Docker, `terraform
validate` y `dbt parse`.

> **Windows con Control de aplicaciones inteligente:** la política puede bloquear las extensiones
> compiladas de Beam (`ImportError: DLL load failed while importing stats`). En ese caso las
> pruebas se corren en WSL con un entorno aparte:
> `UV_PROJECT_ENVIRONMENT=$HOME/.venvs/p2-cobre uv sync --locked && UV_PROJECT_ENVIRONMENT=$HOME/.venvs/p2-cobre uv run pytest`.

## Estructura

```
comun/        esquema del evento (pydantic) y catálogo de equipos
simulator/    generador de lecturas y episodios; publica a stdout, archivo o Pub/Sub
pipeline/     pipeline Beam: parseo, dedup, ventanas, anomalías y salidas
notifier/     suscriptor de alertas → Slack / log
dbt/          staging y marts sobre BigQuery (seeds generados desde equipos.yaml)
terraform/    Pub/Sub, BigQuery, GCS, IAM (validado, sin aplicar)
scripts/      setup del emulador, evaluación de la detección, demo en Dataflow
tests/        pytest + TestStream
```

## Decisiones de diseño

| Decisión | Por qué | Alternativas descartadas |
|---|---|---|
| Dedup en 64 baldes con poda sin timers | `DeduplicatePerKey` (un timer por `event_id`) atrasaba el DirectRunner varios minutos con 5 eventos/s | `DeduplicatePerKey`; dedup solo en BigQuery |
| Dedup en tiempo de procesamiento | Los duplicados at-least-once llegan segundos después del original, aunque el evento venga atrasado | Tiempo de evento: un evento muy tardío expiraría al llegar y su duplicado pasaría |
| Streaming inserts a BigQuery | Latencia de segundos y sin expansion service en Java | Storage Write API (requiere Java desde Python) |
| Vistas `v_*` deduplican y suman paneles | El `WriteToBigQuery` de Python no permite fijar el `insertId` | Tablas MERGE periódicas |
| Notificador: el silencio se registra solo si el envío funcionó | Si Slack falla, el reintento de Pub/Sub debe notificarse; antes se descartaba como repetición y la alerta se perdía (preferir at-least-once en alertas) | Registrar antes de enviar (at-most-once) |
| Notificador: mensajes ilegibles se descartan con `ack` y log de error | Un mensaje que no es JSON nunca va a procesarse; con `nack` giraría hasta expirar | `nack` indefinido; DLQ de Pub/Sub con `max_delivery_attempts` (lo ideal en la nube, queda pendiente en Terraform) |
| Validar opciones antes de lanzar (`--salida bigquery` exige proyecto) | Fallar rápido en el cliente y no con un job ya lanzado escribiendo en `None:mineria.x` | Validar en el worker |
| Test de regresión de detección con pisos, no valores exactos | Detecta degradaciones sin volverse frágil ante cambios menores del simulador | Comparar el JSON exacto |
| `.gitattributes` con LF | CI, Docker y WSL son Linux; evita diffs de CRLF (el chequeo de seeds usa `git diff`) | Depender de `core.autocrlf` de cada máquina |

## Estado y pendientes

Hecho: simulador, pipeline, notificador, Docker Compose (probado de punta a punta con el
emulador), Terraform (`validate` OK), dbt (`parse` OK), CI y 35 pruebas.

Pendiente:

- Aplicar Terraform y probar la salida a BigQuery y `dbt build` (requiere confirmar el proyecto de
  GCP).
- Suscripción dead-letter en Pub/Sub para el notificador (`dead_letter_policy`).
- Demo acotada en Dataflow con `scripts/dataflow_demo.ps1`.
- Dashboard (Looker Studio o Grafana) y webhook real de Slack.
- El detector procesa en orden de llegada y no de `ts_evento`; con atrasos de pocos minutos la
  diferencia es despreciable, pero un evento muy tardío actualiza la media fuera de orden.
