# Verificación end-to-end

Escenario iniciado en `2026-12-01T22:55:00Z`; 1585 registros enviados a Kafka.

## Qué se envió (manifiesto del productor)

```json
{
  "total_records": 1585,
  "normal": 1504,
  "legacy_v1": 127,
  "duplicate": 38,
  "out_of_order": 28,
  "late": 1,
  "burst": 6,
  "scripted": 2,
  "invalid": 6,
  "malformed_json": 1,
  "unknown_event_type": 1,
  "missing_zone": 1,
  "timestamp_without_tz": 1,
  "unknown_schema_version": 1,
  "key_mismatch": 1,
  "scripted_after_close": 1,
  "too_late": 1,
  "distinct_valid_events": 1541
}
```

## Qué debía pasar (oráculo)

```json
{
  "counted": 1540,
  "upcasted_v1": 127,
  "duplicate_dropped": 38,
  "late_accepted": 12,
  "dlq": 6,
  "too_late_dropped": 1
}
```

## Comparación sink vs oráculo (ventanas asentadas)

- Resultados lógicos esperados: **294**
- Coinciden exactamente: **294**
- Diferencias: **0**
- Filas inesperadas: **0**

## Anomalías inyectadas y resultado observado

- **Tardío aceptado** `PNL-0021` ALARMA_INCENDIO (evento 2026-12-01T23:02:30Z): fila final pane 6 `ON_TIME`, 1 alarma(s).
- **Demasiado tardío** `PNL-0030` ALARMA_INTRUSION (evento 2026-12-01T23:13:20Z): NO se contó, como se esperaba.
- **Duplicados**: 38 copias descartadas por event_id; ninguna ventana cuenta dos veces el mismo evento (ver comparación).
- **Ráfaga** `PNL-0013` en 2026-12-01T23:05:00Z: 6 alarmas.
- **DLQ**: 6 registros inválidos esperados.
- **Esquema v1**: 127 eventos actualizados a v2.

## Tabla materializada por zona (SQLite)

| Zona | Ventana (UTC) | Pane | Señales | Alarmas | Por tipo |
|---|---|---|---|---|---|
| Centro | 22:55–23:00 | 15 (ON_TIME) | 31 | 0 | DESARMADO=1, TEST_PERIODICO=30 |
| Recoleta | 22:55–23:00 | 17 (ON_TIME) | 32 | 0 | ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| Sajonia | 22:55–23:00 | 15 (ON_TIME) | 32 | 0 | ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| San Vicente | 22:55–23:00 | 17 (ON_TIME) | 34 | 0 | DESARMADO=4, TEST_PERIODICO=30 |
| Trinidad | 22:55–23:00 | 16 (ON_TIME) | 35 | 1 | ALARMA_INTRUSION=1, ARMADO=2, DESARMADO=2, TEST_PERIODICO=30 |
| Villa Morra | 22:55–23:00 | 20 (ON_TIME) | 32 | 0 | ARMADO=2, TEST_PERIODICO=30 |
| Centro | 23:00–23:05 | 14 (ON_TIME) | 33 | 0 | ARMADO=1, DESARMADO=2, TEST_PERIODICO=30 |
| Recoleta | 23:00–23:05 | 17 (ON_TIME) | 32 | 1 | ALARMA_INTRUSION=1, ARMADO=1, TEST_PERIODICO=30 |
| Sajonia | 23:00–23:05 | 16 (ON_TIME) | 34 | 2 | ALARMA_INCENDIO=1, ALARMA_INTRUSION=1, DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| San Vicente | 23:00–23:05 | 16 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Trinidad | 23:00–23:05 | 15 (ON_TIME) | 33 | 0 | ARMADO=1, DESARMADO=2, TEST_PERIODICO=30 |
| Villa Morra | 23:00–23:05 | 16 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Centro | 23:05–23:10 | 17 (ON_TIME) | 33 | 1 | ALARMA_INTRUSION=1, ARMADO=2, TEST_PERIODICO=30 |
| Recoleta | 23:05–23:10 | 19 (ON_TIME) | 34 | 0 | ARMADO=2, DESARMADO=2, TEST_PERIODICO=30 |
| Sajonia | 23:05–23:10 | 16 (ON_TIME) | 32 | 0 | DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| San Vicente | 23:05–23:10 | 21 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Trinidad | 23:05–23:10 | 19 (ON_TIME) | 31 | 0 | ARMADO=1, TEST_PERIODICO=30 |
| Villa Morra | 23:05–23:10 | 19 (ON_TIME) | 37 | 6 | ALARMA_INTRUSION=6, ARMADO=1, TEST_PERIODICO=30 |
| Centro | 23:10–23:15 | 18 (ON_TIME) | 32 | 0 | ARMADO=2, TEST_PERIODICO=30 |
| Recoleta | 23:10–23:15 | 20 (ON_TIME) | 33 | 0 | ARMADO=2, DESARMADO=1, TEST_PERIODICO=30 |
| Sajonia | 23:10–23:15 | 19 (ON_TIME) | 34 | 1 | ARMADO=1, DESARMADO=2, PANICO=1, TEST_PERIODICO=30 |
| San Vicente | 23:10–23:15 | 19 (ON_TIME) | 32 | 0 | DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Trinidad | 23:10–23:15 | 19 (ON_TIME) | 31 | 0 | FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Villa Morra | 23:10–23:15 | 18 (ON_TIME) | 32 | 0 | ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| Centro | 23:15–23:20 | 16 (ON_TIME) | 33 | 0 | ARMADO=1, DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Recoleta | 23:15–23:20 | 18 (ON_TIME) | 33 | 0 | FALLA_ENERGIA=3, TEST_PERIODICO=30 |
| Sajonia | 23:15–23:20 | 19 (ON_TIME) | 35 | 0 | ARMADO=2, DESARMADO=2, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| San Vicente | 23:15–23:20 | 21 (ON_TIME) | 33 | 0 | ARMADO=1, DESARMADO=2, TEST_PERIODICO=30 |
| Trinidad | 23:15–23:20 | 18 (ON_TIME) | 33 | 1 | ALARMA_INTRUSION=1, ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| Villa Morra | 23:15–23:20 | 22 (ON_TIME) | 34 | 0 | ARMADO=2, DESARMADO=2, TEST_PERIODICO=30 |
| Centro | 23:20–23:25 | 18 (ON_TIME) | 33 | 0 | ARMADO=2, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Recoleta | 23:20–23:25 | 20 (ON_TIME) | 32 | 0 | ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| Sajonia | 23:20–23:25 | 18 (ON_TIME) | 31 | 0 | ARMADO=1, TEST_PERIODICO=30 |
| San Vicente | 23:20–23:25 | 20 (ON_TIME) | 36 | 1 | ALARMA_INTRUSION=1, ARMADO=3, DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Trinidad | 23:20–23:25 | 20 (ON_TIME) | 32 | 0 | DESARMADO=2, TEST_PERIODICO=30 |
| Villa Morra | 23:20–23:25 | 23 (ON_TIME) | 36 | 3 | ALARMA_INTRUSION=3, ARMADO=1, DESARMADO=2, TEST_PERIODICO=30 |
| Centro | 23:25–23:30 | 17 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Recoleta | 23:25–23:30 | 20 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Sajonia | 23:25–23:30 | 14 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| San Vicente | 23:25–23:30 | 18 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Trinidad | 23:25–23:30 | 18 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Villa Morra | 23:25–23:30 | 20 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Centro | 23:30–23:35 | 15 (EARLY) | 30 | 0 | TEST_PERIODICO=30 |
| Recoleta | 23:30–23:35 | 19 (EARLY) | 30 | 0 | TEST_PERIODICO=30 |
| Sajonia | 23:30–23:35 | 16 (EARLY) | 30 | 0 | TEST_PERIODICO=30 |
| San Vicente | 23:30–23:35 | 18 (EARLY) | 30 | 0 | TEST_PERIODICO=30 |
| Trinidad | 23:30–23:35 | 19 (EARLY) | 30 | 0 | TEST_PERIODICO=30 |
| Villa Morra | 23:30–23:35 | 18 (EARLY) | 30 | 0 | TEST_PERIODICO=30 |

## Paneles con alarmas (SQLite)

| Panel | Ventana (UTC) | Pane | Señales | Alarmas | Por tipo |
|---|---|---|---|---|---|
| PNL-0004 | 22:55–23:00 | 6 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, DESARMADO=1, TEST_PERIODICO=5 |
| PNL-0009 | 23:00–23:05 | 5 (ON_TIME) | 6 | 1 | ALARMA_INTRUSION=1, TEST_PERIODICO=5 |
| PNL-0021 | 23:00–23:05 | 6 (ON_TIME) | 7 | 1 | ALARMA_INCENDIO=1, DESARMADO=1, TEST_PERIODICO=5 |
| PNL-0032 | 23:00–23:05 | 5 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, ARMADO=1, TEST_PERIODICO=5 |
| PNL-0013 | 23:05–23:10 | 9 (ON_TIME) | 11 | 6 | ALARMA_INTRUSION=6, TEST_PERIODICO=5 **RÁFAGA** |
| PNL-0024 | 23:05–23:10 | 6 (ON_TIME) | 6 | 1 | ALARMA_INTRUSION=1, TEST_PERIODICO=5 |
| PNL-0003 | 23:10–23:15 | 6 (ON_TIME) | 6 | 1 | PANICO=1, TEST_PERIODICO=5 |
| PNL-0010 | 23:15–23:20 | 6 (ON_TIME) | 6 | 1 | ALARMA_INTRUSION=1, TEST_PERIODICO=5 |
| PNL-0001 | 23:20–23:25 | 6 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, DESARMADO=1, TEST_PERIODICO=5 |
| PNL-0005 | 23:20–23:25 | 7 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, DESARMADO=1, TEST_PERIODICO=5 |
| PNL-0025 | 23:20–23:25 | 6 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, ARMADO=1, TEST_PERIODICO=5 |
| PNL-0031 | 23:20–23:25 | 6 (ON_TIME) | 6 | 1 | ALARMA_INTRUSION=1, TEST_PERIODICO=5 |
