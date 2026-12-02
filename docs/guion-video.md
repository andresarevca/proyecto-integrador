# Guion del video de demostración (≈ 6 minutos)

Dos presentadores. **Integrante 1** presenta el problema, el contrato y la pipeline en vivo. **Integrante 2** presenta las anomalías, la verificación y las garantías.

## Antes de grabar

1. `make clean && make up`. La primera construcción tarda hasta 10 minutos.
2. Esperar a que el job figure `RUNNING` en <http://localhost:8081> y dejar pasar unos 15 s más para que KafkaIO tome las particiones.
3. Abrir tres ventanas, con la letra de la terminal grande (≥ 16 pt):
   - **A**: terminal para los comandos;
   - **B**: `make logs` corriendo;
   - **C**: navegador con la Flink UI.
4. Dejar abiertos en el editor `docs/arquitectura.png`, `src/alarmas_streaming/contracts.py` y la sección 5 de `docs/documento-tecnico.md` (tabla "Semántica por tramo").
5. Definir un alias para no tipear el prefijo de Docker en cámara:

   ```bash
   alias admin='docker compose run --rm --no-deps tools python -m alarmas_streaming.admin'
   ```

> **Grabar por tramos.** El escenario se envía en tiempo real (≈40 min) y las ventanas terminan de cerrarse unos 2 minutos después. Conviene grabar las escenas 1–3, lanzar el productor, grabar la escena 4 mientras corre y grabar el resto cuando terminó. Los cortes se notan menos que los silencios.

---

## Escena 1 · El problema (0:00–0:40) — Integrante 1

**Pantalla:** `docs/arquitectura.png`.

> "Una central de monitoreo recibe señales de cientos de paneles de alarma. En la práctica, esas señales llegan mal: el panel reintenta y la misma señal llega dos veces, un corte de GPRS hace que llegue un minuto tarde, y algún sensor defectuoso dispara intrusiones en ráfaga.
> Construimos una pipeline que lee de Kafka, procesa con Apache Beam sobre Flink en **tiempo de evento** y publica, cada 5 minutos, cuántas señales y alarmas hubo por panel y por zona. El operador ve qué paneles están en ráfaga; el supervisor ve la carga por zona."

**Señalar** en el diagrama, de izquierda a derecha: productor → Kafka → Beam/Flink → tópico compactado → SQLite.

## Escena 2 · El contrato (0:40–1:30) — Integrante 1

**Pantalla:** `contracts.py`, y al lado un evento v2 y uno v1 (por ejemplo, de `samples/escenario_demo.jsonl`).

> "Todo empieza por el contrato del evento. Cada señal trae un `event_id` determinista: si el panel reintenta, el id es el mismo, y eso nos permite deduplicar. El `event_time` es la hora del panel, siempre en UTC, y es el que usamos para las ventanas, no la hora de llegada.
> La clave de Kafka es `panel_id`, con 6 particiones. Así las señales de un panel quedan ordenadas y un reintento cae en la misma partición que el original.
> Algunos paneles viejos todavía mandan el esquema v1; los actualizamos a v2 al leerlos. Lo que no cumple el contrato no se pierde: va a una DLQ con el motivo del rechazo."

## Escena 3 · La pipeline corriendo (1:30–2:00) — Integrante 1

**Pantalla:** Flink UI (ventana C): lista de jobs y luego el grafo de operadores.

> "Este es el job en Flink, en estado RUNNING. La pipeline está escrita en Python con Beam y se ejecuta en Flink a través del job server portable. Para leer y escribir Kafka usamos KafkaIO, que es un conector Java: Beam lo invoca entre lenguajes."

**Señalar:** el estado `RUNNING`, el grafo y, si se ve, la pestaña de checkpoints.

## Escena 4 · Llegan los datos (2:00–3:00) — Integrante 1

**Pantalla:** en la ventana A,

```bash
make producer
```

y enseguida pasar a la ventana B (`make logs`).

> "Ahora mandamos el escenario: 36 paneles y 40 minutos de señales, en tiempo real. Adentro hay duplicados, desorden, un evento tardío, uno demasiado tardío, seis inválidos y paneles con esquema v1.
> En los logs, cada línea es una revisión que llega a la tabla. Primero aparecen panes **EARLY**: resultados parciales cada 10 segundos, mientras la ventana sigue abierta. Cuando el watermark pasa el fin de la ventana llega el pane **ON_TIME**, el definitivo."

**Señalar:**
- una línea `pane=0(EARLY)` y, más abajo, la de la misma ventana con `ON_TIME`;
- la línea de `PNL-0013` que termina en `<- RÁFAGA` (6 intrusiones en una ventana: el sensor defectuoso).

> "Este es el panel con el sensor defectuoso: seis intrusiones en cinco minutos, y queda marcado en ráfaga."

## Escena 5 · Tardíos (3:00–4:00) — Integrante 2

**Pantalla:** ventana A.

```bash
admin peek --grep "panel_5m|PNL-0021" --limit 50
```

> "Ahora, las anomalías una por una. El panel 21 tuvo un corte de cobertura: mandó un aviso de incendio que llegó un minuto después del cierre de su ventana.
> Acá está esa ventana: primero salió el pane ON_TIME con **6** señales. Como el atraso entra en los 2 minutos de tolerancia, Beam reabre el resultado y emite un pane **LATE** con **7**. El acumulado se corrige, no se pierde la señal."

**Señalar:** las dos revisiones de la misma `window_start`: `pane_index` 0 `ON_TIME` con `signals: 6`, y `pane_index` 1 `LATE` con `signals: 7`.

> "Distinto es el caso del panel 30: su intrusión llegó tres minutos después de esa tolerancia. Ahí Beam ya cerró la ventana definitivamente y la descarta: no aparece en ningún resultado. Es una decisión explícita: preferimos resultados estables a esperar indefinidamente."

## Escena 6 · Duplicados e inválidos (4:00–4:40) — Integrante 2

**Pantalla:** ventana B, filtrando los duplicados del panel 3 (o buscar `PNL-0003` en el log):

```bash
docker compose logs taskmanager | grep "duplicado descartado" | grep PNL-0003
```

> "El panel 3 mandó un pánico, y su reintento lo reenvió dos veces más, una de ellas después del cierre de la ventana. Las copias tienen el mismo `event_id`, así que la deduplicación las descarta: el pánico cuenta **una** vez."

Luego, en la ventana A:

```bash
admin peek --topic alarmas.senales.dlq.v1
```

> "Y estos son los seis inválidos en la DLQ, cada uno con su motivo: JSON roto, tipo de evento desconocido, sin zona, hora sin zona horaria, versión de esquema desconocida y una clave que no coincide con el panel."

## Escena 7 · Verificación e idempotencia (4:40–5:30) — Integrante 2

**Pantalla:** ventana A.

```bash
make verify
make idempotency
```

> "¿Cómo sabemos que el resultado es correcto? Tenemos un oráculo que calcula el resultado esperado sin Beam, directamente sobre el escenario. `make verify` compara la tabla contra ese oráculo: todas las ventanas asentadas coinciden, cero diferencias.
> Y la tabla es idempotente: `make idempotency` vuelve a leer todo el tópico de resultados, y después lo lee al revés. La tabla queda idéntica, porque cada fila se actualiza solo si el pane que llega es igual o más nuevo que el que ya tiene."

**Señalar:** la línea con las ventanas coincidentes y `0` diferencias; en idempotencia, "tabla idéntica" y la cantidad de panes viejos ignorados en orden inverso.

## Escena 8 · Garantías y cierre (5:30–6:00) — Integrante 2

**Pantalla:** tabla "Semántica por tramo" del documento técnico.

> "Para cerrar, lo que garantizamos. Cada tramo es at-least-once: puede haber repeticiones en Kafka o en la salida de Beam. Por eso **no** decimos exactly-once de punta a punta. Lo que sí garantizamos, y acabamos de mostrar, es que el estado final es el mismo aunque haya duplicados en cualquier tramo.
> Los límites conocidos están en el documento: por ejemplo, los eventos demasiado tardíos se descartan sin quedar registrados. Como mejora, irían a un tópico de auditoría. Gracias."

---

## Plan B

Si Flink no levanta el día de la grabación, la demo se puede hacer con `scripts/local_demo.sh` (mismas transformaciones en el DirectRunner). En ese caso, decirlo en la escena 3 en vez de mostrar la Flink UI, y usar los archivos de `evidencia/local/`: `07_panes_PNL-0021.jsonl` para la escena 5, `runner_beam.log` y `06_dlq.jsonl` para la 6, y `03_verificacion.json` / `05_idempotencia.json` para la 7.
