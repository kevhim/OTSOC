# P10.1 — End-to-End Runtime & Risk/Incident Evidence

- **Scenario:** `S5-A2` (`execution_id = 6cef7b04-71c1-4935-815d-c5eccebfc58d`, `2026-12-27T17:46:22.652717Z`–`17:46:22.659656Z`)
- **Zeek Connection UID:** `CdzcnI2SdjlPYhTix1` (`172.28.20.20` `hmi-sim` → `172.28.20.10:5020` `plc-sim`)
- **Modbus Transactions (`ot_modbus_transactions`):** `8` `MATCHED` `WRITE` rows (`tx_id` 1–4, `fc = 5`).
- **Risk Assessments (`ot_risk_assessments`):** `12` new rows (`risk_score = 15`, `risk_level = LOW`, `rule_version = p8-v1`, `factors = {"modbus_write": 15}`, `reason = modbus_write_fc=5`), e.g. `0e0a9dc3-d2f0-5950-8949-cabe8161f19c` (`assessed_at = 2026-12-27 17:46:22.657488+00`).
- **Incident Scope:** `S5-A2` emits `INFO`-severity `ot.modbus` `WRITE` events, which intentionally produce `LOW` risk assessments without creating false-positive `ot_incidents` (incidents require `HIGH`/`CRITICAL`/`FATAL` severity, `ids.alert`, or `modbus_exception` per `CorrelateAndAssessRiskTx`).
