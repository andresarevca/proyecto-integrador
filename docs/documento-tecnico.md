# Pipeline de señales de alarma con Kafka y Apache Beam

**Proyecto integrador · Streaming de datos y sus aplicaciones · Maestría en IA (FPUNA)**

**Integrantes:** Belén Fleitas, Elías Arévalo

---

## 1. Problema y usuarios

Una central de monitoreo de alarmas en Asunción recibe señales de miles de paneles instalados en casas y comercios: intrusiones, incendio, pánico, cortes de energía, armado y desarmado, y un latido periódico (`TEST_PERIODICO`) que confirma que el panel sigue conectado. Las señales llegan por GPRS o línea telefónica, y eso trae tres problemas reales:

- **Reintentos.** Si el panel no recibe confirmación, reenvía la misma señal. Sin control, un pánico se cuenta dos o tres veces.
- **Desorden y atrasos.** Un corte de cobertura hace que una señal vieja llegue minutos después que otras más nuevas.
- **Sensores defectuosos.** Un detector en mal estado dispara muchas intrusiones seguidas y satura a los operadores.

El pipeline resume, cada 5 minutos de **tiempo de evento**, lo que pasó en cada panel y en cada zona de la ciudad. Lo usan dos perfiles:

| Usuario | Qué mira | Decisión que habilita |
|---|---|---|
| Operador de guardia | paneles en **ráfaga** (3 o más alarmas en 5 min) | priorizar el llamado al cliente o marcar el sensor para mantenimiento |
| Supervisor de la central | señales y alarmas por **zona** y ventana | reforzar operadores en la zona con más carga; detectar cortes masivos (muchas `FALLA_ENERGIA`) |

Métricas publicadas por ventana: total de señales, alarmas, conteo por tipo de evento, cantidad de paneles con alarma y, por panel, la marca de ráfaga.

## 2. Arquitectura

![Arquitectura](arquitectura.png)

| # | Componente | Qué hace |
|---|---|---|
| 1 | **Receptora** (`producer.py`, `generator.py`) | Genera un guion reproducible (semilla fija) de 36 paneles durante 40 minutos de tiempo de evento y lo envía en tiempo real (≈40 min), porque en Flink el watermark de KafkaIO avanza con el reloj. También reproduce un JSONL histórico (`samples/escenario_demo.jsonl`) trasladando los tiempos al presente. Inyecta duplicados, desorden, tardíos, inválidos y paneles con esquema v1. |
| 2 | **Kafka** `alarmas.senales.v1` | Tópico de entrada: 6 particiones, clave `panel_id`, timestamp del registro = `event_time`. |
| 3 | **Beam sobre Flink** (`pipeline.py`, `transforms.py`) | Lee con KafkaIO, valida el contrato, asigna tiempo de evento, aplica ventanas fijas de 5 min, deduplica por `event_id`, agrega por panel y por zona con `CombinePerKey`, y escribe resultados y DLQ con KafkaIO. |
| 4 | **Kafka** `alarmas.ventanas.v1` | Tópico de salida compactado; clave `aggregate_id`. |
| 5 | **Materializador** (`materializer.py`, `sink.py`) | Hace upsert idempotente en SQLite (`data/serving.db`), la tabla que consultaría un tablero. |
| — | **Verificación** (`oracle.py`, `verify.py`) | Recalcula sin Beam el resultado esperado a partir del manifiesto del productor y lo compara ventana por ventana con la tabla. |

**Runner y modo de ejecución.** Apache Beam 2.74 (SDK Python) con `PortableRunner` contra el job server `beam_flink1.19_job_server`, en modo `--streaming`, paralelismo 2 (un JobManager y dos TaskManagers). KafkaIO es un conector Java: el expansion service lo incorpora al grafo y Flink lo ejecuta como proceso dentro de cada TaskManager, igual que en el laboratorio de la clase 7. Flink hace checkpoints cada 30 s del estado de ventanas y deduplicación.

## 3. Contrato de eventos, tópicos y claves

### 3.1 Evento (esquema v2)

```json
{
  "schema_version": 2,
  "event_id": "3f0c9e1a2b7d4c55e8a1f0b2",
  "key": "PNL-0007",
  "event_time": "2026-09-30T02:32:30Z",
  "event_type": "ALARMA_INTRUSION",
  "payload": {"account_id": "CTA-1007", "zone": "Villa Morra", "sensor_zone": 3, "signal_dbm": -71}
}
```

- **`event_id`**: hash determinista de panel, tipo, tiempo y secuencia. Un reintento reenvía exactamente los mismos bytes, así que el id sirve para deduplicar.
- **`key`**: el `panel_id`. Es clave de negocio y de partición.
- **`event_time`**: cuándo ocurrió en el panel, ISO-8601 en UTC. Se rechaza cualquier tiempo sin zona horaria: asumir una zona en silencio corre todas las ventanas.
- **`payload`**: lo necesario para agregar (zona) y datos de contexto.

**Validación.** Se envía a la DLQ, con el error y el registro original, todo lo que no cumple: JSON mal formado, tipo de evento desconocido, falta de zona, tiempo sin zona horaria, versión de esquema desconocida, o clave de Kafka distinta de `key` (el evento cayó en la partición de otro panel).

**Evolución del esquema.** Los paneles con firmware viejo emiten la **v1**, un JSON plano (`panel_id`, `zona`, `zona_sensor`, sin sobre). El decodificador la sube a v2 completando con `null` lo que no existía y anota `source_schema_version=1`. La regla es: los campos nuevos son opcionales; una versión desconocida no se adivina, va a la DLQ. En la demo, 3 de 36 paneles emiten v1 (127 eventos).

### 3.2 Tópicos

| Tópico | Particiones | Clave | Configuración | Propósito |
|---|---|---|---|---|
| `alarmas.senales.v1` | 6 | `panel_id` | retención 7 días, `CreateTime` | fuente de verdad para replay |
| `alarmas.ventanas.v1` | 6 | `aggregate_id` | `cleanup.policy=compact` | resultados; converge a la última revisión de cada ventana |
| `alarmas.senales.dlq.v1` | 1 | `panel_id` | retención 14 días | inválidos para revisión manual |

### 3.3 Clave y particiones

**Por qué `panel_id`.** Kafka garantiza orden solo dentro de una partición. Con `panel_id` como clave, todas las señales de un panel se leen en el orden en que llegaron, y las copias de un reintento caen en la misma partición que el original. Esto importa para el watermark: KafkaIO con `CreateTime` calcula el watermark por partición como el máximo timestamp visto, así que el tiempo de evento de cada partición avanza de forma monótona salvo por los atrasos reales.

Alternativas descartadas: el `event_id` reparte mejor pero mezcla un panel entre particiones; el `account_id` concentraría en una partición caliente a un cliente corporativo con muchas sucursales; la zona tiene solo 6 valores y convertiría a la zona Centro en un cuello de botella.

**Por qué 6 particiones.** Permiten hasta 6 lectores en paralelo (hoy el pipeline usa 2) y crecer sin repartir claves. Con 36 paneles el reparto real fue desigual: entre 171 y 349 registros por partición. Con pocas claves el hash no promedia bien; con los miles de paneles de una central real el reparto se empareja. Una ráfaga de un sensor defectuoso es una clave caliente acotada: son decenas de señales, no miles, y la agregación incremental combina antes del shuffle.

El productor usa el particionador `murmur2_random`, el mismo que los clientes Java, para que la partición de un panel no cambie según el lenguaje del productor.

### 3.4 Esquema de salida

```json
{
  "schema_version": 1,
  "aggregate_id": "panel_5m|PNL-0021|2026-09-30T02:30:00Z",
  "metric_type": "panel_5m",
  "dimension": "PNL-0021",
  "window_start": "2026-09-30T02:30:00Z",
  "window_end": "2026-09-30T02:35:00Z",
  "pane_index": 1,
  "pane_timing": "LATE",
  "signals": 7,
  "alarms": 1,
  "by_type": {"ALARMA_INCENDIO": 1, "DESARMADO": 1, "TEST_PERIODICO": 5},
  "panels_with_alarm": 1,
  "burst": false
}
```

`aggregate_id` identifica el **resultado lógico**, no el intento: todas las revisiones de la misma ventana comparten la clave. Hay dos métricas: `panel_5m` (con `burst`) y `zona_5m`.

## 4. Tiempo de evento y ventanas

- **Timestamps.** El productor pone `event_time` como timestamp del registro Kafka y KafkaIO lee con `timestamp_policy=CreateTime`. Además, el pipeline reasigna el timestamp de Beam desde el `event_time` del contrato, así que el cálculo no depende de cómo se configuró el tópico.
- **Ventana fija de 5 minutos.** Es el intervalo con que un operador evalúa si un panel está en ráfaga, y alinea las ventanas de todos los paneles para comparar zonas. Una ventana deslizante daría una detección algo más temprana a cambio de multiplicar los resultados por cada deslizamiento; una de sesión no sirve para el supervisor, que necesita cortes regulares.
- **Watermark.** Por partición es el máximo timestamp visto; el global es el mínimo entre particiones. El replay ancla el escenario al próximo borde de 5 minutos, así el tiempo de evento nunca queda por detrás del reloj, algo que KafkaIO interpretaría como que todo llega tarde.
- **Allowed lateness de 2 minutos.** Cubre cortes breves de cobertura. Más tolerancia retrasa el cierre definitivo y mantiene más estado.
- **Trigger.** `AfterWatermark` con pane **EARLY** cada 10 s de procesamiento (para el tablero), pane **ON_TIME** al pasar el watermark y un pane **LATE** por cada evento tardío aceptado.
- **Acumulación ACCUMULATING.** Cada pane trae el total completo de la ventana. Encaja con un sink que reemplaza por clave: el último pane pisa al anterior. El costo es reemitir el total y que un sink que solo agrega filas contaría varias veces.

| Caso | Condición | Resultado |
|---|---|---|
| a tiempo | llega antes de que el watermark pase el fin de su ventana | entra en EARLY/ON_TIME |
| fuera de orden | llega después de eventos más nuevos, antes del fin | entra normal (el orden de llegada no importa) |
| tardío aceptado | watermark > fin, pero ≤ fin + 2 min | pane LATE con el total actualizado |
| demasiado tardío | watermark > fin + 2 min | Beam lo descarta; no cambia ningún resultado |

## 5. Duplicados, idempotencia y semántica de entrega

**Deduplicación.** Después de ventanear, los eventos se agrupan por `event_id` en un `DoFn` con estado. El estado (un booleano "ya visto") vive por `(event_id, ventana)`. El runner lo borra solo cuando la ventana expira (**fin de ventana + lateness**); no usamos un temporizador propio porque en el runner portable de Flink retiene el watermark y los tardíos dejan de detectarse. Desde ese momento Beam ya no acepta eventos para esa ventana, así que no se pierde garantía y el estado no crece sin límite. El horizonte de deduplicación es, entonces, desde la primera copia hasta fin + 2 min. Una copia posterior sería descartada igual por tardía. A diferencia de agrupar con `GroupByKey`, la primera copia pasa de inmediato y no espera al trigger.

**Idempotencia del sink.** El materializador hace:

```sql
INSERT ... ON CONFLICT (aggregate_id) DO UPDATE SET ...
WHERE excluded.pane_index >= window_stats.pane_index
```

Reaplicar un mensaje deja la fila igual; un pane viejo que llega después de uno nuevo no pisa el valor más completo. El offset se confirma recién después del upsert.

**Semántica por tramo.**

| Tramo | Garantía | Mecanismo |
|---|---|---|
| Panel → Kafka | at-least-once | el panel reintenta; el productor es idempotente (evita duplicados de red dentro de la sesión, no los de negocio) |
| Kafka → Beam | at-least-once | offsets de KafkaIO guardados en los checkpoints de Flink (cada 30 s); ante una falla se relee desde el último checkpoint |
| Dentro de Beam | cada `event_id` cuenta una vez por ventana | deduplicación con estado + horizonte |
| Beam → Kafka | at-least-once | `WriteToKafka` sin transacciones: un reintento puede repetir un pane |
| Kafka → SQLite | at-least-once con resultado único | upsert por `aggregate_id` con guarda de `pane_index` |

**No afirmamos exactly-once end-to-end.** Lo que sí se garantiza y se demuestra es que el **estado materializado** es el mismo aunque haya duplicados en cualquier tramo.

## 6. Pruebas y evidencia

| Prueba | Qué demuestra |
|---|---|
| `test_contracts.py` (13) | contrato, upcast v1→v2, UTC, cada motivo de rechazo, clave de Kafka vs clave de negocio |
| `test_event_time.py` (9, `TestStream`) | pane ON_TIME con un evento fuera de orden; duplicado descartado; tardío dentro del lateness produce pane LATE acumulado; duplicado tardío y evento demasiado tardío no generan revisión; panes EARLY monótonos; salida lateral de inválidos |
| `test_aggregation_and_sink.py` (5) | `CombineFn`: combinar parciales = un solo paso; upsert, pane viejo ignorado, reentrega y desorden dejan la misma tabla |
| `test_source.py` (7) | misma semilla, mismo guion; están todos los casos adversos; exportar y reproducir desde archivo conserva ids y traslada tiempos |
| `test_full_scenario.py` (1) | escenario completo en Beam con el watermark de KafkaIO: todas las ventanas asentadas coinciden con el oráculo |
| `make smoke` | fuente → Kafka → Beam/Flink → Kafka → SQLite con tópicos nuevos; falla si difiere del oráculo |

**Resultado de la corrida end-to-end** (`evidencia/local/`), escenario de 1.585 registros:

- 294 de 294 ventanas asentadas coinciden exactamente con el oráculo; 0 diferencias.
- 38 duplicados descartados por `event_id` (el log de Beam lista cada uno).
- El panel `PNL-0021` recibió un incendio 60 s después del cierre de su ventana: la ventana pasó de pane 0 `ON_TIME` con 6 señales a pane 1 `LATE` con 7.
- La intrusión de `PNL-0030`, que llegó 3 minutos después de fin + lateness, no se contó.
- `PNL-0013` quedó marcado en ráfaga con 6 intrusiones en una ventana.
- 6 registros inválidos en la DLQ, cada uno con su motivo; 127 eventos v1 actualizados a v2.
- En el tópico de resultados hubo 110 panes EARLY, 336 ON_TIME y 8 LATE.
- Idempotencia: al releer los 454 mensajes de resultados y reaplicarlos (y también en orden inverso), la tabla quedó idéntica; en orden inverso se ignoraron 118 panes viejos.

## 7. Supuestos, límites y mejoras

**Supuestos.** El reloj de los paneles es confiable dentro de unos segundos. Los paneles reintentan con el mismo `event_id`. Dos minutos de atraso cubren la mayoría de los cortes.

**Límites conocidos.**

- La deduplicación cubre copias dentro de la misma ventana y su lateness. Una copia que llegue más tarde se descarta por tardía, así que no se cuenta dos veces, pero tampoco se registra que existió.
- El watermark de `CreateTime` depende de que todas las particiones reciban datos. Una partición sin tráfico frena el cierre de ventanas hasta que KafkaIO la considera al día. En la demo, los latidos periódicos de cada panel mantienen todas las particiones activas.
- `WriteToKafka` no es transaccional: el tópico de resultados puede tener panes repetidos. La compactación y el upsert los absorben, pero un consumidor que solo sume mensajes contaría de más.
- Los eventos descartados por demasiado tardíos no quedan registrados en un tópico: Beam los elimina antes de la agregación.
- El sink es SQLite local: sirve para demostrar idempotencia, no para varios lectores concurrentes.
- La evidencia de este repositorio se generó con el runner local y un broker compatible con el protocolo Kafka, porque en el entorno de desarrollo no había acceso a Docker Hub ni a Maven (ver `evidencia/LEEME.md`). La ejecución con Flink y Apache Kafka se reproduce con `make demo`.

**Mejoras posibles.** Enviar los demasiado tardíos a un tópico de auditoría con un trigger propio antes de descartarlos; escritura transaccional a Kafka con checkpoints para exactly-once entre Beam y Kafka; ventanas deslizantes (5 min cada 1 min) para detectar ráfagas antes; un tablero sobre SQLite o sobre el tópico compactado; métricas de Beam exportadas a Prometheus.

## 8. Integrantes y contribuciones

| Integrante | Contribución principal |
|---|---|
| Belén Fleitas | Contrato de eventos (v1/v2, DLQ), pipeline Beam (ventanas, tardíos, deduplicación y agregación), oráculo y verificación end-to-end |
| Elías Arévalo | Productor sintético y replay, infraestructura Docker/Flink/Kafka, materializador SQLite idempotente, pruebas de idempotencia y documentación |
