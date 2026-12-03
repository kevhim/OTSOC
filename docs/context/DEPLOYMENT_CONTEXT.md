# Deployment Context

Agents deployed on endpoints. Server is Docker composed.

## Production Quarantine Encryption Configuration

Production deployments of `server/cmd/worker` MUST enable mandatory cryptographic quarantine protection:

1. **Generate & Store Secret Key (never commit secrets to Git):**
   - Generate a 32-byte key (for example: `openssl rand -hex 32` or base64 encoding of 32 random bytes).
   - Store the key in the host secret manager or a root-owned `0600` environment file excluded from version control and container images.
2. **Required Worker Environment Variables:**
   ```bash
   QUARANTINE_ENCRYPTION_KEY="<64-hex-or-base64-32-byte-secret>"
   QUARANTINE_REQUIRE_ENCRYPTION="true"
   ```
   - Invalid or missing keys fail startup immediately without logging the key value and refuse unencrypted (`RESTRICTED_GZIP`) quarantine writes (`RESTRICTED_GZIP` is development/CI fallback compression only, NOT encryption).
3. **Safe Key Rotation Procedure (Single Active Key Architecture):**
   Because the current schema validates `AES_256_GCM` against the worker's single active `QUARANTINE_ENCRYPTION_KEY` without per-row `key_id` metadata, perform rotation during a brief maintenance window:
   1. Stop `worker` cleanly so no concurrent quarantine writes occur while Valkey buffers incoming messages durably in `ot_events_stream` / PEL.
   2. Back up PostgreSQL `quarantined_conflict_events`.
   3. Using an authorized offline maintenance utility/session with `OLD_KEY` and `NEW_KEY` held only in protected process environment: for every `protection_mode = 'AES_256_GCM'` row in `quarantined_conflict_events` (single serializable PostgreSQL transaction), unseal & verify `payload_sha256` with `OLD_KEY` + AAD, re-seal with a fresh CSPRNG 12-byte nonce + `NEW_KEY` + identical AAD, and update `(payload_nonce, protected_payload)`.
   4. Replace `QUARANTINE_ENCRYPTION_KEY` in the secret store/environment with `NEW_KEY` (keeping `QUARANTINE_REQUIRE_ENCRYPTION=true`), verify read/unseal on a quarantined test sample if present, and restart `worker`. Notice any messages queued in Valkey while `worker` stopped recover automatically via `XAUTOCLAIM` and seal under `NEW_KEY`.
