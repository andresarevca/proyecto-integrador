# Evidencia de ejecución

## `local/` — corrida end-to-end generada durante el desarrollo

Recorrido: productor → Kafka → Beam → Kafka → SQLite → verificación.

| Archivo | Contenido |
|---|---|
| `demo.log` | pasos ejecutados por `scripts/local_demo.sh` |
| `01_topicos.json` | creación de tópicos |
| `02_productor.log` | 1.585 registros enviados, desglosados por tipo de anomalía y por partición |
| `runner_beam.log` | log de Beam: cada duplicado descartado y cada inválido enviado a la DLQ |
| `materializador.log` | cada revisión aplicada al sink (`UPSERT` / `IGNORADO`) |
| `03_verificacion.json` | 294/294 ventanas asentadas coinciden con el oráculo |
| `verificacion.md` | reporte legible: anomalías inyectadas y su resultado, tablas por zona y por panel |
| `04_inspeccion.json` | mensajes por partición en los tres tópicos; lag 0 en ambos grupos |
| `05_idempotencia.json` | reentrega completa y en orden inverso: tabla idéntica |
| `06_dlq.jsonl` | los 6 registros de la DLQ con su motivo |
| `07_panes_PNL-0021.jsonl` | revisiones de la ventana con el evento tardío: ON_TIME (6) → LATE (7) |

**Importante: cómo se generó.** El entorno de desarrollo no tenía acceso a Docker Hub ni a Maven Central, así que no se podían descargar las imágenes de Kafka y Flink ni el JAR del expansion service de KafkaIO. Por eso esta corrida usó:

- un broker que habla el protocolo Kafka (`kfake`, de la librería franz-go) en lugar de Apache Kafka, con los mismos clientes (`confluent-kafka`), tópicos, particiones, claves y timestamps;
- el runner local (`local_runner.py`), que ejecuta las **mismas transformaciones** de `transforms.py` en el DirectRunner de Beam, reproduciendo el orden de llegada y la regla de watermark de KafkaIO `CreateTime`.

La lógica evaluada (ventanas, tardíos, deduplicación, agregación, DLQ, sink idempotente) es la misma que corre en Flink. Lo que esta corrida **no** prueba es la integración con KafkaIO y Flink.

## Evidencia con Flink (a generar antes de entregar)

```bash
make demo        # escribe evidencia/verificacion.md e evidencia/inspeccion.json
make idempotency
make smoke       # escribe evidencia/smoke-<id>.json
```

Conviene agregar capturas de la Flink UI (job en RUNNING, grafo de operadores, checkpoints) y grabar el video siguiendo `docs/guion-video.md`.
