# Pipeline de señales de alarma · Kafka + Apache Beam + Flink

Proyecto integrador del curso **Streaming de datos y sus aplicaciones** (Maestría en IA, FPUNA).

Una central de monitoreo recibe señales de paneles de alarma. El pipeline las lee de Kafka, las procesa con Apache Beam sobre Flink usando **tiempo de evento**, ventanas fijas de 5 minutos, deduplicación por `event_id` y tolerancia a atrasos, y publica por panel y por zona cuántas señales y alarmas hubo, marcando los paneles en **ráfaga**. Los resultados terminan en un tópico compactado y en una tabla SQLite con upsert idempotente.

![Arquitectura](docs/arquitectura.png)

- Documento técnico: [`docs/documento-tecnico.md`](docs/documento-tecnico.md) (también en PDF)
- Evidencia de ejecución: [`evidencia/`](evidencia/LEEME.md)

**Integrantes:** Belén Fleitas, Elías Arévalo — ver contribuciones al final.

---

## Prerrequisitos

- Docker con Docker Compose v2 y **al menos 8 GB de RAM** asignados a Docker (Flink usa dos TaskManagers).
- `make` y `curl`.
- Para correr las pruebas fuera de Docker: [uv](https://docs.astral.sh/uv/) (instala Python 3.12 solo).
- En Mac con Apple Silicon las imágenes de Flink/Beam corren emuladas (`linux/amd64`): funciona, pero el primer arranque es lento.

La primera construcción descarga las imágenes de Kafka, Flink y Beam y el JAR de KafkaIO; puede tardar 10 minutos.

## Demo de un comando

```bash
make demo
```

Hace, en orden:

1. Borra cualquier estado anterior (tópicos, tabla y manifiesto).
2. Levanta Kafka (KRaft), crea los tópicos, levanta Flink, el job server de Beam, el job del pipeline y el materializador.
3. Espera a que el job esté `RUNNING` en Flink.
4. Envía el escenario en tiempo real: 36 paneles, 40 minutos de tiempo de evento (≈40 min de reloj), con duplicados, desorden, un evento tardío, uno demasiado tardío, 6 inválidos y paneles con esquema v1.
5. Espera a que se cierren las ventanas.
6. Compara la tabla con el resultado esperado y escribe `evidencia/verificacion.md`. Si algo difiere, termina con error.

Mientras corre, podés mirar:

| Qué | Dónde |
|---|---|
| Job, operadores, métricas y checkpoints | Flink UI en <http://localhost:8081> |
| Cada revisión que llega al sink (`UPSERT` / `IGNORADO`, ráfagas) | `make logs` |
| Mensajes por partición y lag de cada grupo | `make inspect` |
| La DLQ | `docker compose run --rm tools python -m alarmas_streaming.admin peek --topic alarmas.senales.dlq.v1` |
| Las revisiones de una ventana | `docker compose run --rm tools python -m alarmas_streaming.admin peek --grep "panel_5m\|PNL-0021"` |
| La tabla final | `sqlite3 data/serving.db "select dimension, window_start, pane_timing, signals, alarms, burst from window_stats where alarms > 0"` |

## Comandos

| Comando | Qué hace |
|---|---|
| `make test` | 35 pruebas: contrato, `CombineFn`, sink, fuente, ventanas y tardíos con `TestStream`, escenario completo contra el oráculo |
| `make up` | levanta la pila sin enviar datos |
| `make producer` | envía el escenario (con la pila levantada) |
| `make verify` | compara SQLite con el oráculo → `evidencia/verificacion.md` |
| `make idempotency` | relee todo el tópico de resultados y en orden inverso; la tabla no debe cambiar |
| `make inspect` | mensajes por partición y lag por grupo |
| `make smoke` | prueba aislada de punta a punta con tópicos nuevos; código de salida ≠ 0 si falla |
| `make logs` | logs del pipeline, materializador y TaskManagers |
| `make down` / `make clean` | detener / detener y borrar todo el estado |

### Fuente de datos

- **Sintética** (por defecto): `python -m alarmas_streaming.producer --seed 7 --speedup 1`. Misma semilla, mismos eventos, ids y anomalías. En Flink el watermark de KafkaIO avanza con el reloj, así que la verificación contra el oráculo solo vale a ×1; `REPLAY_SPEEDUP=30 make demo` sirve para un recorrido rápido sin verificación.
- **Replay histórico**: `python -m alarmas_streaming.producer --from-file samples/escenario_demo.jsonl`. El archivo trae los tiempos anclados al 2026-01-01; el replay los traslada al presente conservando las distancias y el orden de llegada.
- **Regenerar el archivo de ejemplo**: `make export-sample`.

### Modo liviano sin Flink

Si la máquina no soporta la pila Flink, `scripts/local_demo.sh` usa solo el broker Kafka y ejecuta las **mismas transformaciones** en el DirectRunner de Beam. Consume en vivo y reproduce el orden de llegada con la regla de watermark de KafkaIO:

```bash
docker compose up -d kafka kafka-init
uv sync
KAFKA_BOOTSTRAP_SERVERS=localhost:29092 ./scripts/local_demo.sh
```

No reemplaza la ejecución oficial con KafkaIO sobre Flink; está para verificar la lógica cuando no hay recursos.

## Estructura

```
src/alarmas_streaming/
  contracts.py     contrato de eventos v2, upcast de v1, validación
  generator.py     guion sintético reproducible con anomalías
  producer.py      envío a Kafka (sintético o replay de JSONL) + manifiesto
  transforms.py    validación, ventanas, deduplicación, CombineFn, formato de salida
  pipeline.py      KafkaIO → Beam → KafkaIO sobre Flink (PortableRunner)
  local_runner.py  mismo grafo en DirectRunner (modo liviano)
  sink.py          upsert idempotente en SQLite
  materializer.py  consumidor del tópico de resultados
  oracle.py        resultado esperado, calculado sin Beam
  verify.py        comparación sink vs oráculo y reporte
  admin.py         creación de tópicos, inspección de lag, lectura de mensajes
tests/             pruebas (pytest)
scripts/           demo.sh, smoke.py, local_demo.sh, replay_idempotency.py
docker/flink/      imagen de Flink con los SDK de Beam y configuración
samples/           escenario exportado para replay histórico
docs/              documento técnico y diagrama
evidencia/         salidas de ejecución
```

## Decisiones principales

| Tema | Decisión |
|---|---|
| Clave y particiones | `panel_id`, 6 particiones: orden por panel y duplicados en la misma partición |
| Timestamps | `event_time` del dominio, también como timestamp del registro Kafka (`CreateTime`) |
| Ventana | fija de 5 min, allowed lateness 2 min, panes EARLY cada 10 s, ON_TIME y LATE, modo ACCUMULATING |
| Duplicados | `DoFn` con estado por `(event_id, ventana)` y timer que libera en fin + lateness |
| Agregación | `CombinePerKey` con un `CombineFn` incremental, por panel y por zona |
| Salida | tópico compactado por `aggregate_id` + upsert en SQLite solo si `pane_index` es igual o mayor |
| Semántica | at-least-once en cada tramo, estado final efectivamente único; **no** se afirma exactly-once end-to-end |

La justificación completa está en el documento técnico.

## Integrantes y contribuciones

| Integrante | Contribución principal |
|---|---|
| Belén Fleitas | Contrato de eventos (v1/v2, DLQ), pipeline Beam (ventanas, tardíos, deduplicación y agregación), oráculo y verificación end-to-end |
| Elías Arévalo | Productor sintético y replay, infraestructura Docker/Flink/Kafka, materializador SQLite idempotente, pruebas de idempotencia y documentación |
