# Security Context

Passive-first OT safety. No aggressive scanning or destructive actions in OT networks.

## Conflict Quarantine Cryptography & Secret Hygiene

- **Cryptographic Protection (`AES_256_GCM`) vs Development Compression (`RESTRICTED_GZIP`)**:
  - `AES_256_GCM` uses a 32-byte symmetric key (`QUARANTINE_ENCRYPTION_KEY`), CSPRNG 12-byte nonce, AAD binding (`tenant_id|device_id|stream_generation_id|seq_no|incoming_event_id|conflict_reason`), and `payload_sha256` verification to encrypt sensitive `metadata`, `command_line` arguments, IP addresses (`src`/`dst`), and payload contents at rest inside `quarantined_conflict_events`.
  - **`RESTRICTED_GZIP` is NOT encryption.** It provides only lossless `gzip` compression combined with PostgreSQL table privilege isolation (`REVOKE ALL ON TABLE quarantined_conflict_events FROM PUBLIC`) as a zero-config development/CI fallback. Any DB superuser or authorized SQL reader on `quarantined_conflict_events` can gunzip `RESTRICTED_GZIP` rows.
- **Fail-Closed Mandatory Production Enforcement**:
  - Production `worker` instances MUST set `QUARANTINE_REQUIRE_ENCRYPTION=true` and `QUARANTINE_ENCRYPTION_KEY` (64 hex chars or base64 encoding 32 bytes). Missing, blank, or malformed keys fail closed at startup (`ParseQuarantineEncryptionKey` / `NewRepositoryWithQuarantineConfig`) and at `sealQuarantinedEvent()` without falling back to `RESTRICTED_GZIP` and without acknowledging pending Valkey messages.
- **No Secrets or Plaintext Payloads in Logs/Errors**:
  - Conflict diagnostics (`stream_generation_conflicts`), Valkey `ot_events_dlq` summaries (`conflictDLQPayload`), application logs, `/v1/events`, and `/v1/alerts` never include `QUARANTINE_ENCRYPTION_KEY`, `metadata`, `command_line`, IP addresses, or raw event payloads.
