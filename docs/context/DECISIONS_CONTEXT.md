# Decisions Context

SQLite is the durability boundary. Identity is authoritative in DB. Idempotency via event_id.
- ADR `0008-sqlite-group-writer.md` and `docs/decisions/PHASE4_3_8B_OWNER_DECISION_PACKET_AND_INTEGRATION_PLAN.md` record the Dec 12, 2026 project-owner authorization (`A–J`, with `E` & `H` modified) for feature-flagged `SQLiteGroupWriter` (`Enabled = false` by default). `StorageBudgetBytes = 0`, `50 MiB` SQLite quota, and retention/compaction policies remain unchanged and unapproved.
