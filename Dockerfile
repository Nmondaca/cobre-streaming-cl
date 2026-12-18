# Imagen única para el simulador, el pipeline (DirectRunner), el notificador y el setup del
# emulador. En Dataflow, el pipeline corre en los workers administrados de Google, no aquí.
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.13 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

# Dependencias primero, para aprovechar la caché de capas
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --no-dev --group pipeline --no-install-project

COPY comun ./comun
COPY simulator ./simulator
COPY pipeline ./pipeline
COPY notifier ./notifier
COPY scripts ./scripts

RUN useradd --create-home --uid 1000 mineria && mkdir -p /app/data && chown mineria /app/data
USER mineria

CMD ["python", "-m", "simulator.main", "--help"]
