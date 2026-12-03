# Event Context

Events are the primary data structure for the OT SOC pipeline.

## Architectural Invariants
- **Canonical Event Contract Location**: 
  - JSON: `schemas/events.json`
  - Go: `pkg/events/canonical.go`
- **Current Schema Version**: The current schema version is `1.0.0`.
- **event_id semantics**: The `event_id` is a UUID generated at the edge, strictly immutable, and acts as the universal deduplication key across the entire pipeline.
- **seq_no semantics**: 
  - `seq_no` is strictly monotonically increasing for durably committed events within a device.
  - Gaps are allowed.
  - Gaps are observable telemetry-gap indicators.
  - `seq_no` is for ordering/gap detection, not deduplication.
- **device_id & stream_generation_id semantics (Phase 4 Slice 1)**:
  - `device_id` and `stream_generation_id` (UUID) are optional on wire ONLY as a matched pair: either both omitted (legacy `LEGACY_UNATTRIBUTED` events, never collapsed into one shared generation) or both present with non-nil UUID `stream_generation_id` and `seq_no >= 1` (`ATTESTED_STREAM`, unique on `(device_id, stream_generation_id, seq_no)` centrally).
  - `tenant`: The overarching customer/organization.
  - `site`: A physical location or logical grouping within a tenant.
  - `asset`: The specific OT machinery or endpoint being monitored.
  - `device`: The hardware/software agent instance running the collection.
- **No Second CanonicalEvent Type**: There is strictly one `CanonicalEvent` type used throughout the system; we do not maintain separate internal vs. external event types.
