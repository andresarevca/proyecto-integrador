# Verificación end-to-end

Escenario iniciado en `2026-09-30T02:25:00Z`; 1585 registros enviados a Kafka.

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

- **Tardío aceptado** `PNL-0021` ALARMA_INCENDIO (evento 2026-09-30T02:32:30Z): fila final pane 1 `LATE`, 1 alarma(s).
- **Demasiado tardío** `PNL-0030` ALARMA_INTRUSION (evento 2026-09-30T02:43:20Z): NO se contó, como se esperaba.
- **Duplicados**: 38 copias descartadas por event_id; ninguna ventana cuenta dos veces el mismo evento (ver comparación).
- **Ráfaga** `PNL-0013` en 2026-09-30T02:35:00Z: 6 alarmas.
- **DLQ**: 6 registros inválidos esperados.
- **Esquema v1**: 127 eventos actualizados a v2.

## Tabla materializada por zona (SQLite)

| Zona | Ventana (UTC) | Pane | Señales | Alarmas | Por tipo |
|---|---|---|---|---|---|
| Centro | 02:25–02:30 | 1 (ON_TIME) | 31 | 0 | DESARMADO=1, TEST_PERIODICO=30 |
| Recoleta | 02:25–02:30 | 1 (ON_TIME) | 32 | 0 | ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| Sajonia | 02:25–02:30 | 1 (ON_TIME) | 32 | 0 | ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| San Vicente | 02:25–02:30 | 1 (ON_TIME) | 34 | 0 | DESARMADO=4, TEST_PERIODICO=30 |
| Trinidad | 02:25–02:30 | 1 (ON_TIME) | 35 | 1 | ALARMA_INTRUSION=1, ARMADO=2, DESARMADO=2, TEST_PERIODICO=30 |
| Villa Morra | 02:25–02:30 | 1 (ON_TIME) | 32 | 0 | ARMADO=2, TEST_PERIODICO=30 |
| Centro | 02:30–02:35 | 1 (ON_TIME) | 33 | 0 | ARMADO=1, DESARMADO=2, TEST_PERIODICO=30 |
| Recoleta | 02:30–02:35 | 1 (ON_TIME) | 32 | 1 | ALARMA_INTRUSION=1, ARMADO=1, TEST_PERIODICO=30 |
| Sajonia | 02:30–02:35 | 2 (LATE) | 34 | 2 | ALARMA_INCENDIO=1, ALARMA_INTRUSION=1, DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| San Vicente | 02:30–02:35 | 1 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Trinidad | 02:30–02:35 | 1 (ON_TIME) | 33 | 0 | ARMADO=1, DESARMADO=2, TEST_PERIODICO=30 |
| Villa Morra | 02:30–02:35 | 1 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Centro | 02:35–02:40 | 1 (ON_TIME) | 33 | 1 | ALARMA_INTRUSION=1, ARMADO=2, TEST_PERIODICO=30 |
| Recoleta | 02:35–02:40 | 2 (LATE) | 34 | 0 | ARMADO=2, DESARMADO=2, TEST_PERIODICO=30 |
| Sajonia | 02:35–02:40 | 0 (ON_TIME) | 32 | 0 | DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| San Vicente | 02:35–02:40 | 1 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Trinidad | 02:35–02:40 | 0 (ON_TIME) | 31 | 0 | ARMADO=1, TEST_PERIODICO=30 |
| Villa Morra | 02:35–02:40 | 1 (ON_TIME) | 37 | 6 | ALARMA_INTRUSION=6, ARMADO=1, TEST_PERIODICO=30 |
| Centro | 02:40–02:45 | 2 (LATE) | 32 | 0 | ARMADO=2, TEST_PERIODICO=30 |
| Recoleta | 02:40–02:45 | 1 (ON_TIME) | 33 | 0 | ARMADO=2, DESARMADO=1, TEST_PERIODICO=30 |
| Sajonia | 02:40–02:45 | 1 (ON_TIME) | 34 | 1 | ARMADO=1, DESARMADO=2, PANICO=1, TEST_PERIODICO=30 |
| San Vicente | 02:40–02:45 | 1 (ON_TIME) | 32 | 0 | DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Trinidad | 02:40–02:45 | 1 (ON_TIME) | 31 | 0 | FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Villa Morra | 02:40–02:45 | 1 (ON_TIME) | 32 | 0 | ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| Centro | 02:45–02:50 | 1 (ON_TIME) | 33 | 0 | ARMADO=1, DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Recoleta | 02:45–02:50 | 1 (ON_TIME) | 33 | 0 | FALLA_ENERGIA=3, TEST_PERIODICO=30 |
| Sajonia | 02:45–02:50 | 0 (ON_TIME) | 35 | 0 | ARMADO=2, DESARMADO=2, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| San Vicente | 02:45–02:50 | 1 (ON_TIME) | 33 | 0 | ARMADO=1, DESARMADO=2, TEST_PERIODICO=30 |
| Trinidad | 02:45–02:50 | 0 (ON_TIME) | 33 | 1 | ALARMA_INTRUSION=1, ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| Villa Morra | 02:45–02:50 | 1 (ON_TIME) | 34 | 0 | ARMADO=2, DESARMADO=2, TEST_PERIODICO=30 |
| Centro | 02:50–02:55 | 1 (ON_TIME) | 33 | 0 | ARMADO=2, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Recoleta | 02:50–02:55 | 1 (ON_TIME) | 32 | 0 | ARMADO=1, DESARMADO=1, TEST_PERIODICO=30 |
| Sajonia | 02:50–02:55 | 1 (ON_TIME) | 31 | 0 | ARMADO=1, TEST_PERIODICO=30 |
| San Vicente | 02:50–02:55 | 2 (LATE) | 36 | 1 | ALARMA_INTRUSION=1, ARMADO=3, DESARMADO=1, FALLA_ENERGIA=1, TEST_PERIODICO=30 |
| Trinidad | 02:50–02:55 | 1 (ON_TIME) | 32 | 0 | DESARMADO=2, TEST_PERIODICO=30 |
| Villa Morra | 02:50–02:55 | 1 (ON_TIME) | 36 | 3 | ALARMA_INTRUSION=3, ARMADO=1, DESARMADO=2, TEST_PERIODICO=30 |
| Centro | 02:55–03:00 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Recoleta | 02:55–03:00 | 1 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Sajonia | 02:55–03:00 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| San Vicente | 02:55–03:00 | 1 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Trinidad | 02:55–03:00 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Villa Morra | 02:55–03:00 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Centro | 03:00–03:05 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Recoleta | 03:00–03:05 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Sajonia | 03:00–03:05 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| San Vicente | 03:00–03:05 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Trinidad | 03:00–03:05 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |
| Villa Morra | 03:00–03:05 | 0 (ON_TIME) | 30 | 0 | TEST_PERIODICO=30 |

## Paneles con alarmas (SQLite)

| Panel | Ventana (UTC) | Pane | Señales | Alarmas | Por tipo |
|---|---|---|---|---|---|
| PNL-0004 | 02:25–02:30 | 1 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, DESARMADO=1, TEST_PERIODICO=5 |
| PNL-0009 | 02:30–02:35 | 1 (ON_TIME) | 6 | 1 | ALARMA_INTRUSION=1, TEST_PERIODICO=5 |
| PNL-0021 | 02:30–02:35 | 1 (LATE) | 7 | 1 | ALARMA_INCENDIO=1, DESARMADO=1, TEST_PERIODICO=5 |
| PNL-0032 | 02:30–02:35 | 0 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, ARMADO=1, TEST_PERIODICO=5 |
| PNL-0013 | 02:35–02:40 | 0 (ON_TIME) | 11 | 6 | ALARMA_INTRUSION=6, TEST_PERIODICO=5 **RÁFAGA** |
| PNL-0024 | 02:35–02:40 | 1 (ON_TIME) | 6 | 1 | ALARMA_INTRUSION=1, TEST_PERIODICO=5 |
| PNL-0003 | 02:40–02:45 | 0 (ON_TIME) | 6 | 1 | PANICO=1, TEST_PERIODICO=5 |
| PNL-0010 | 02:45–02:50 | 0 (ON_TIME) | 6 | 1 | ALARMA_INTRUSION=1, TEST_PERIODICO=5 |
| PNL-0001 | 02:50–02:55 | 0 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, DESARMADO=1, TEST_PERIODICO=5 |
| PNL-0005 | 02:50–02:55 | 1 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, DESARMADO=1, TEST_PERIODICO=5 |
| PNL-0025 | 02:50–02:55 | 1 (ON_TIME) | 7 | 1 | ALARMA_INTRUSION=1, ARMADO=1, TEST_PERIODICO=5 |
| PNL-0031 | 02:50–02:55 | 0 (ON_TIME) | 6 | 1 | ALARMA_INTRUSION=1, TEST_PERIODICO=5 |
