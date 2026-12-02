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
# La expansión cross-language (un servicio Java por transform de Kafka) puede
# tardar varios minutos en máquinas cargadas: esperamos hasta 10 min (300 × 2s),
# pero cortamos antes si el contenedor del pipeline se cae.
for i in $(seq 1 300); do
  if curl -fsS http://localhost:8081/jobs/overview 2>/dev/null | grep -q '"state":"RUNNING"'; then
    echo "job RUNNING (${i}×2s)"; break
  fi
  if [ -z "$(docker compose ps -q --status running pipeline)" ]; then
    echo "el contenedor del pipeline terminó; ver: docker compose logs pipeline"; exit 1
  fi
  [ "$i" = 300 ] && { echo "el job no arrancó en 10 min; ver: docker compose logs pipeline"; exit 1; }
  [ $((i % 15)) = 0 ] && echo "  … esperando ($((i * 2))s)"
  sleep 2
done

# RUNNING en Flink no significa que los workers del SDK ya estén procesando:
# arrancarlos tarda minutos. Si el escenario se envía antes, Beam lo lee de
# golpe y el watermark no se comporta como en tiempo real (los "demasiado
# tardíos" dejan de serlo). Un checkpoint completado garantiza que todas las
# tareas están corriendo.
echo "esperando el primer checkpoint (todas las tareas listas)"
JID=$(curl -fsS http://localhost:8081/jobs/overview | grep -o '"jid":"[^"]*"' | head -1 | cut -d'"' -f4)
for i in $(seq 1 300); do
  done_ckpts=$(curl -fsS "http://localhost:8081/jobs/$JID/checkpoints" 2>/dev/null \
    | grep -o '"completed":[0-9]*' | head -1 | cut -d: -f2)
  if [ "${done_ckpts:-0}" -ge 1 ]; then echo "checkpoint completado (${i}×2s)"; break; fi
  [ "$i" = 300 ] && { echo "ningún checkpoint en 10 min; ver Flink UI"; exit 1; }
  [ $((i % 15)) = 0 ] && echo "  … esperando checkpoint ($((i * 2))s)"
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
# En máquinas cargadas los workers del SDK tardan minutos en arrancar después
# de RUNNING: reintentamos hasta 10 min (20 × 30s) antes de declarar falla.
for i in $(seq 1 20); do
  if docker compose run --rm --no-deps tools python -m alarmas_streaming.verify \
       --report evidencia/verificacion.md >/tmp/alarmas-verify.out 2>&1; then
    cat /tmp/alarmas-verify.out; break
  fi
  if [ "$i" = 20 ]; then cat /tmp/alarmas-verify.out; exit 1; fi
  echo "  … la tabla todavía no coincide con el oráculo; reintento en 30s ($i/20)"
  sleep 30
done
docker compose run --rm --no-deps tools python -m alarmas_streaming.admin inspect | tee evidencia/inspeccion.json
echo
echo "Reporte: evidencia/verificacion.md   |   Flink UI: http://localhost:8081"
