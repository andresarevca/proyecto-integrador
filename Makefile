.PHONY: help install test lint check up demo producer verify inspect idempotency logs smoke down clean \
        export-sample local-kafka-demo

help:  ## Muestra los comandos disponibles
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-18s %s\n", $$1, $$2}'

install:  ## Instala dependencias locales (uv)
	uv sync --frozen

test:  ## Pruebas unitarias, de ventanas (TestStream) y del escenario completo
	uv run pytest -v

lint:  ## ruff + validación del compose
	uv run ruff check .
	docker compose config --quiet

up:  ## Levanta Kafka, Flink, job server, pipeline y materializador
	docker compose up -d --build kafka kafka-init jobmanager taskmanager beam-job-server pipeline materializer

demo:  ## Demo completa de un comando: arranca todo, envía el escenario y verifica
	./scripts/demo.sh

producer:  ## Envía el escenario sintético (con la pila ya levantada)
	docker compose --profile demo run --rm producer

verify:  ## Compara la tabla SQLite con el oráculo y escribe evidencia/verificacion.md
	docker compose run --rm --no-deps tools python -m alarmas_streaming.verify --report evidencia/verificacion.md

inspect:  ## Mensajes por partición y lag de los grupos de consumidores
	docker compose run --rm --no-deps tools python -m alarmas_streaming.admin inspect

logs:  ## Logs del pipeline y del materializador
	docker compose logs --follow --tail=100 pipeline materializer taskmanager

idempotency:  ## Relee el tópico de resultados y comprueba que la tabla no cambia
	docker compose run --rm --no-deps tools python scripts/replay_idempotency.py

smoke:  ## Smoke test aislado (tópicos nuevos); falla si el sink difiere del oráculo
	docker compose --profile smoke up --build --abort-on-container-exit --exit-code-from smoke smoke

down:  ## Detiene todo (conserva volúmenes)
	docker compose --profile demo --profile tools --profile smoke down

clean:  ## Detiene todo y borra tópicos, estado y tabla materializada
	docker compose --profile demo --profile tools --profile smoke down -v --remove-orphans
	rm -f data/*.db data/*.json

export-sample:  ## Regenera samples/escenario_demo.jsonl (replay histórico)
	uv run python -m alarmas_streaming.producer --export samples/escenario_demo.jsonl

local-kafka-demo:  ## Sin Docker/Java: requiere un Kafka en localhost:29092 (ver README)
	./scripts/local_demo.sh
