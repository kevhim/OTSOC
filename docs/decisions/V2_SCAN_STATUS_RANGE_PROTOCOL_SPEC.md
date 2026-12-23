# v2 Scan-Status Range Protocol Specification (`/v2/scan-status-ranges`)

**Status:** Experimental / Draft for External Receiver Maintainer Review (Disabled by default; v1 `/v1/scan-statuses` unchanged).

## 1. Capability Negotiation
- Client sends `X-OTSOC-Range-Protocol: v2` only when explicitly enabled.
- Receiver advertises v2 support via `200 OK` on `/v2/scan-status-ranges` (or `404 Not Found` when unsupported, triggering explicit failure/fallback without silent range loss).

## 2. Request Contract (`POST /v2/scan-status-ranges`)
```json
{
  "range_id": "t1:d1:g1:1-100",
  "tenant_id": "t1",
  "device_id": "d1",
  "stream_generation_id": "g1",
  "start_seq": 1,
  "end_seq": 100
}
```
- **Idempotency:** Receiver keys durability on `(tenant_id, device_id, stream_generation_id, range_id)` and must commit before returning `200 OK`.

## 3. Response Contract (`200 OK`)
```json
{
  "accepted_ranges": [[1, 60]],
  "pending_ranges": [[61, 100]]
}
```
- `accepted_ranges` and `pending_ranges` must be mutually exclusive and within `[start_seq, end_seq]`.
- Findings and exceptional states continue to use individual `/v1/scan-statuses` records.
