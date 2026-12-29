# Implementation Roadmap

This roadmap tracks the incremental delivery of the RedCyberFox OT SOC platform.

## Phase 0 — Bootstrap: COMPLETE

- Git repository, project structure, coding standards, Docker Compose, local Linux environment, issue tracking, basic CI.

## Phase 1 — Vertical Slice: COMPLETE

- One simple agent event -> HTTPS API -> queue -> worker -> PostgreSQL -> dashboard alert.
- Free stack: Go, PostgreSQL, Valkey, React
- Exit / proof: One test endpoint produces a visible alert end-to-end.

## Phase 2 — Endpoint Alpha: COMPLETE / FROZEN

- **2A — Agent Foundation**: COMPLETE
- **2B — SQLite + Offline Sync**: COMPLETE / FROZEN
- **2C — Process Telemetry**: COMPLETE
- **2D — Filesystem Telemetry**: COMPLETE
- **2E.1 — Inventory**: COMPLETE
- **2E.2 — Network**: COMPLETE
- **2E.3.1 — Windows USB**: COMPLETE
- **2E.3.2 — Linux USB**: COMPLETE
- **2E.4 — Cross-source Regression & Data Integrity**: COMPLETE / FROZEN

*Note*: The repository contains preparatory work for passive OT sensing (Phase 3.1A/3.1B) recorded as "out-of-sequence preparatory OT sensing work already present in the repository". It is preserved without extension and does not alter the official milestone sequence.

## Future Phases (Authoritative Sequence)
- **Phase 3:** Detection Core
- **Phase 4:** Rural Hardening (Official next phase milestone)
- **Phase 5:** OT Lab
- **Phase 6:** Passive OT Sensor
- **Phase 7:** OT Context
- **Phase 8:** Correlation + Risk
- **Phase 9:** Security Hardening
- **Phase 10:** Working Alpha
- **Phase 11:** Intelligence / Search
- **Phase 12:** Resilience / Pilot (PR #13 GATE-06 E2E & PR #14 DB config hardening merged; `GATE-01, 02, 03, 05, 06, 07, 09` **PENDING**)
- **Phase 13:** Sector Expansion (**PAUSED**)

## GitHub Milestones / Phase Mapping

GitHub Milestones map directly to the Phases defined above:

- Phase 0 — Bootstrap
- Phase 1 — Vertical Slice
- Phase 2 — Endpoint Alpha
- Phase 3 — Detection Core
- Phase 4 — Rural Hardening
- Phase 5 — OT Lab
- Phase 6 — Passive OT Sensor
- Phase 7 — OT Context
- Phase 8 — Correlation + Risk
- Phase 9 — Security Hardening
- Phase 10 — Working Alpha
- Phase 11 — Intelligence / Search
- Phase 12 — Resilience / Pilot
- Phase 13 — Sector Expansion

## Git Tagging Policy

A tag may be created only when:
- implementation for that milestone is complete
- required tests pass
- acceptance criteria pass
- working tree is clean
- no known critical security issue remains for that milestone

A tag is a known-good checkpoint, not just a date marker.
