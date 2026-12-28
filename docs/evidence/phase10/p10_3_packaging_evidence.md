# P10.3 — Working Alpha Packaging Evidence

- **Configuration:** `.env.alpha.example` (no real secrets or production credentials).
- **Operator Guide:** `docs/operations/working_alpha_guide.md` (manual startup/shutdown sequence for PostgreSQL + migrations `001`–`011`, Valkey, OT Lab, Zeek/Suricata, API, Worker, OTSensor, Dashboard).
- **Packaging Scope:** Controlled Working Alpha source/configuration bundle; no automated single-command orchestrator claimed.
- **Inherited Phase 9 Conditions:** `P9-F03` (production least-privilege DB role separation), `P9-F04` (manual mTLS cert rotation & handshake/auth revocation), and local `govulncheck`/`pip-audit`/`trivy` unavailability.
