#!/usr/bin/env bash
# Demostración completa con Docker Compose: levanta Kafka + Flink + job Beam +
# materializador, reproduce el escenario con anomalías y verifica el resultado.
set -euo pipefail
cd "$(dirname "$0")/.."

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }

step "0/6 Partiendo de cero (tópicos, estado y tabla anteriores se borran)"
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
rm -f data/serving.db data/manifest.json

step "1/6 Construyendo imágenes y levantando Kafka, Flink, job server, pipeline y materializador"
docker compose up -d --build kafka kafka-init jobmanager taskmanager beam-job-server pipeline materializer

step "2/6 Esperando que el job Beam esté RUNNING en Flink (http://localhost:8081)"
for i in $(seq 1 90); do
  if curl -fsS http://localhost:8081/jobs/overview 2>/dev/null | grep -q '"state":"RUNNING"'; then
    echo "job RUNNING"; break
  fi
  [ "$i" = 90 ] && { echo "el job no arrancó; ver: docker compose logs pipeline"; exit 1; }
  sleep 2
done
sleep 15  # KafkaIO asigna particiones

step "3/6 Tópicos y particiones"
docker compose run --rm --no-deps tools python -m alarmas_streaming.admin inspect

step "4/6 Reproduciendo el escenario (duplicados, desorden, tardíos, inválidos, esquema v1)"
docker compose --profile demo run --rm producer

step "5/6 Esperando que el watermark cierre las ventanas y el materializador se ponga al día"
sleep 30

step "6/6 Verificando la tabla materializada contra el oráculo"
docker compose run --rm --no-deps tools python -m alarmas_streaming.verify --report evidencia/verificacion.md
docker compose run --rm --no-deps tools python -m alarmas_streaming.admin inspect | tee evidencia/inspeccion.json
echo
echo "Reporte: evidencia/verificacion.md   |   Flink UI: http://localhost:8081"
