# Guion del video de demostración (≈ 6 minutos)

Preparación: correr `make clean` y `make up` antes de grabar (la primera construcción tarda). Tener abiertas tres ventanas: terminal, Flink UI (<http://localhost:8081>) y `make logs`.

| Tiempo | Quién | Qué mostrar | Qué decir |
|---|---|---|---|
| 0:00–0:40 | _[Integrante 1]_ | diagrama `docs/arquitectura.png` | El problema: reintentos, cortes de cobertura y sensores defectuosos en una central de alarmas. Qué ve el operador (ráfagas) y el supervisor (carga por zona). |
| 0:40–1:30 | _[Integrante 1]_ | `contracts.py`, un evento v2 y uno v1 | Contrato: `event_id` determinista, clave `panel_id`, `event_time` en UTC, upcast v1→v2, DLQ. Por qué 6 particiones y clave por panel. |
| 1:30–2:00 | _[Integrante 2]_ | Flink UI: job RUNNING y grafo | Beam sobre Flink con el job server portable; KafkaIO como conector Java. |
| 2:00–3:00 | _[Integrante 2]_ | terminal: `make producer`; en paralelo `make logs` | El escenario se reproduce ×30. En los logs aparecen panes EARLY y luego ON_TIME, y la ráfaga de `PNL-0013`. |
| 3:00–4:00 | _[Integrante 3]_ | `admin peek --grep "panel_5m\|PNL-0021"` | **Tardío**: la ventana pasó de ON_TIME con 6 señales a LATE con 7. **Demasiado tardío**: la intrusión de `PNL-0030` no aparece. |
| 4:00–4:40 | _[Integrante 3]_ | `admin peek --topic alarmas.senales.dlq.v1` y el log de duplicados | **Duplicados**: el pánico de `PNL-0003` se reenvió dos veces y cuenta una. **Inválidos**: 6 en la DLQ, cada uno con su motivo. |
| 4:40–5:30 | _[Integrante 4]_ | `make verify` y `make idempotency` | Todas las ventanas asentadas coinciden con el oráculo. Releer el tópico completo, o en orden inverso, deja la tabla igual. |
| 5:30–6:00 | _[Integrante 4]_ | tabla de garantías del documento | Qué garantizamos por tramo, por qué no decimos exactly-once end-to-end, y límites conocidos. |
