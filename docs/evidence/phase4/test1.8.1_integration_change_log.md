# `test1.8.1` Integration Change Log

## Modified Files & Integrated Changes
1. `deployments/dev/docker-compose.yml`:
   - Bound PostgreSQL (`127.0.0.1:5433:5432`) and Valkey (`127.0.0.1:6379:6379`) to loopback.
2. `server/cmd/worker/inbox_processor.go`:
   - Fixed `metadata` column to store `ev.Metadata` (not `item.PayloadJSON`).
   - Added `LEGACY_UNATTRIBUTED` vs `ATTESTED_STREAM` handling based on `DeviceID` and `StreamGenerationID`.
3. `server/internal/api/ingest.go`:
   - Expanded `eventContainsNullChar` to validate all canonical scalar text fields (`SiteID`, `AssetID`, `SensorID`, `Protocol`, `Src`, `Dst`, `RuleID`, `RuleVersion`) and string arrays (`AttckEnterprise`, `AttckICS`, `QualityFlags`).

## Deliberately Not Integrated (Deferred)
- `server/cmd/worker/main.go` (`RunInboxWorker` replacing Valkey consumer): requires explicit ADR-0005 / owner review.
- `server/internal/queue/consumer_group.go` (`NOGROUP` recovery) and `/live` + `/health` split: deferred to dedicated follow-up tasks.
- `agent/internal/collectors/process/sanitize.go` (inline shell `-c` suppression): requires owner sign-off on forensics vs privacy trade-off.

## Verification
- `gofmt -l pkg agent server` and `git diff --check`: exit 0.
- `TestWorkerInboxProcessor_LivePostgres` (`PostgreSQL 16.16`) and `TestIngestHandler_Rejects*` / `TestDurableIngestHandler*`: executed in `task-16260` and `task-16261`.
