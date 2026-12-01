# syntax=docker/dockerfile:1
# Imagen de la aplicación: productor, envío del job Beam, materializador y
# herramientas. Incluye Java 17 porque el expansion service de KafkaIO es Java.
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    ALARMAS_ROOT=/app \
    HOME=/app \
    PATH=/app/.venv/bin:$PATH

RUN apt-get update \
    && apt-get install --yes --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
COPY scripts ./scripts
COPY samples ./samples
RUN uv sync --frozen --no-dev

# Descarga una sola vez el JAR del expansion service de KafkaIO, para que
# enviar el job no dependa de Maven en tiempo de ejecución.
RUN /app/.venv/bin/python -c "from apache_beam.io.kafka import default_io_expansion_service; s=default_io_expansion_service(); a=s.__enter__(); print(a); s.__exit__(None, None, None)"

RUN mkdir -p /app/data /app/evidencia
CMD ["/app/.venv/bin/python", "-m", "alarmas_streaming.materializer"]
