#!/usr/bin/env bash
# Modo liviano sin Flink ni Java: Kafka real + runner local de Beam (DirectRunner).
#
# Útil en máquinas donde la pila Flink no entra en memoria o no hay Docker para
# todo. Necesita un broker Kafka accesible (por defecto el del compose:
# `docker compose up -d kafka` expone localhost:29092).
#
#   KAFKA_BOOTSTRAP_SERVERS=localhost:29092 ./scripts/local_demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:29092}"
OUT="${OUT_DIR:-evidencia/local}"
PY="${PYTHON:-uv run python}"
mkdir -p "$OUT" data
rm -f data/serving.db data/manifest.json

step() { printf '\n==> %s\n' "$*" | tee -a "$OUT/demo.log"; }

step "Broker: $KAFKA_BOOTSTRAP_SERVERS — creando tópicos"
$PY -m alarmas_streaming.admin create | tee "$OUT/01_topicos.json"

step "Arrancando el runner Beam local en segundo plano (consume en vivo)"
$PY -m alarmas_streaming.local_runner --idle-exit 15 > "$OUT/runner_beam.log" 2>&1 &
RUN=$!
sleep 3

step "Productor: escenario sintético en tiempo real acelerado (x30)"
$PY -m alarmas_streaming.producer --speedup 30 2>&1 | tee "$OUT/02_productor.log"

step "Esperando que el runner procese y publique resultados"
wait "$RUN"
tail -n 5 "$OUT/runner_beam.log"

step "Materializando resultados en SQLite (upsert idempotente)"
$PY -m alarmas_streaming.materializer --idle-exit 10 > "$OUT/materializador.log" 2>&1
tail -n 8 "$OUT/materializador.log"

step "Verificación contra el oráculo"
$PY -m alarmas_streaming.verify --report "$OUT/verificacion.md" | tee "$OUT/03_verificacion.json"

step "Offsets y lag por grupo"
$PY -m alarmas_streaming.admin inspect --group runner-local-v1 --group materializador-sqlite-v1 \
  | tee "$OUT/04_inspeccion.json"

step "Idempotencia: reentrega completa del tópico de resultados y orden inverso"
$PY scripts/replay_idempotency.py | tee "$OUT/05_idempotencia.json"

step "Contenido de la DLQ y revisiones (panes) de la ventana con el evento tardío"
$PY -m alarmas_streaming.admin peek --topic alarmas.senales.dlq.v1 --limit 10 | tee "$OUT/06_dlq.jsonl"
$PY -m alarmas_streaming.admin peek --grep "panel_5m|PNL-0021" --limit 20 | tee "$OUT/07_panes_PNL-0021.jsonl"
