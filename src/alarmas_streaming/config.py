"""Configuración compartida por productor, pipeline, materializador y pruebas.

Todos los valores se pueden sobrescribir con variables de entorno, para que el
mismo código corra en Docker Compose, en la máquina local o en las pruebas.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

RAW_TOPIC = "alarmas.senales.v1"
STATS_TOPIC = "alarmas.ventanas.v1"
DLQ_TOPIC = "alarmas.senales.dlq.v1"

RAW_PARTITIONS = 6
STATS_PARTITIONS = 6
DLQ_PARTITIONS = 1


@dataclass(frozen=True)
class Settings:
    """Parámetros de ejecución con valores por defecto pensados para Docker."""

    kafka_bootstrap_servers: str = "kafka:9092"
    raw_topic: str = RAW_TOPIC
    stats_topic: str = STATS_TOPIC
    dlq_topic: str = DLQ_TOPIC
    # Ventana fija de 5 minutos: el intervalo en que un operador de la central
    # evalúa si un panel está en ráfaga (sensor defectuoso o evento real).
    window_seconds: int = 300
    # Dos minutos de tolerancia: cubre cortes breves de GPRS/línea del panel.
    allowed_lateness_seconds: int = 120
    # Pane temprano cada 10 s de reloj de pared para el tablero de supervisión.
    early_firing_seconds: int = 10
    # Umbral de alarmas por panel y ventana a partir del cual hay "ráfaga".
    burst_threshold: int = 3
    parallelism: int = 2
    job_endpoint: str = "beam-job-server:8099"
    serving_db: str = "data/serving.db"

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", cls.kafka_bootstrap_servers
            ),
            raw_topic=os.getenv("KAFKA_RAW_TOPIC", RAW_TOPIC),
            stats_topic=os.getenv("KAFKA_STATS_TOPIC", STATS_TOPIC),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", DLQ_TOPIC),
            window_seconds=int(os.getenv("WINDOW_SECONDS", "300")),
            allowed_lateness_seconds=int(os.getenv("ALLOWED_LATENESS_SECONDS", "120")),
            early_firing_seconds=int(os.getenv("EARLY_FIRING_SECONDS", "10")),
            burst_threshold=int(os.getenv("BURST_THRESHOLD", "3")),
            parallelism=int(os.getenv("BEAM_PARALLELISM", "2")),
            job_endpoint=os.getenv("BEAM_JOB_ENDPOINT", cls.job_endpoint),
            serving_db=os.getenv("SERVING_DB", str(project_root() / "data/serving.db")),
        )


def project_root() -> Path:
    configured = os.getenv("ALARMAS_ROOT")
    if configured:
        return Path(configured).resolve()
    return Path(__file__).resolve().parents[2]


def data_dir() -> Path:
    path = project_root() / "data"
    path.mkdir(parents=True, exist_ok=True)
    return path
