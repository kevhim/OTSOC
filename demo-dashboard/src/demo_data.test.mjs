import { describe, it } from 'node:test'
import assert from 'node:assert'
import {
  createDemoSnapshot,
  createLiveTelemetryTick,
  createSimulatedAttackBurst,
} from './demo_data.ts'

describe('Demo Mode Dynamic Timestamp Anchoring & Integrity', () => {
  it('anchors all initial snapshot timestamps strictly to the supplied run time', () => {
    const runTimeA = Date.parse('2027-03-15T14:30:00.000Z')
    const runTimeB = Date.parse('2028-09-02T06:15:42.000Z')

    const snapA = createDemoSnapshot('rural-substation-01', runTimeA)
    const snapB = createDemoSnapshot('rural-substation-01', runTimeB)

    assert.strictEqual(snapA.sessionStartedAt, '2027-03-15T14:30:00.000Z')
    assert.strictEqual(snapB.sessionStartedAt, '2028-09-02T06:15:42.000Z')

    // Newest event is 9s before runTime
    assert.strictEqual(Date.parse(snapA.events[0].occurred_at), runTimeA - 9000)
    assert.strictEqual(Date.parse(snapB.events[0].occurred_at), runTimeB - 9000)

    // Incident timestamp is 8s before runTime
    assert.strictEqual(Date.parse(snapA.incident.detected_at), runTimeA - 8000)
    assert.strictEqual(Date.parse(snapB.incident.detected_at), runTimeB - 8000)

    // Event seq_no values decrease monotonically from newest to oldest
    for (let i = 1; i < snapA.events.length; i++) {
      assert.ok(snapA.events[i - 1].seq_no > snapA.events[i].seq_no)
    }
  })

  it('produces distinct tenant profiles and marks offline ticks as BUFFERED_OFFLINE', () => {
    const now = Date.parse('2026-11-27T10:05:00.000Z')
    const waterSnap = createDemoSnapshot('water-plant-west', now)
    assert.strictEqual(waterSnap.tenantId, 'water-plant-west')
    assert.ok(waterSnap.siteName.includes('Filtration'))

    const tick = createLiveTelemetryTick('water-plant-west', 200, false, 'RESOURCE-SAVER', now)
    assert.strictEqual(tick.occurred_at, '2026-11-27T10:05:00.000Z')
    assert.strictEqual(tick.sync_state, 'BUFFERED_OFFLINE')
    assert.ok(tick.summary.includes('OFFLINE SQLITE WAL'))
  })

  it('builds 4-step attack simulation anchored at exact trigger time with deterministic evidence linkage', () => {
    const triggerMs = Date.parse('2026-12-01T09:12:34.000Z')
    const result = createSimulatedAttackBurst('rural-substation-01', 500, true, triggerMs)

    assert.strictEqual(result.events.length, 4)
    assert.strictEqual(result.alerts.length, 1)
    assert.strictEqual(result.nextSeqNo, 504)
    assert.strictEqual(result.incident.detected_at, '2026-12-01T09:12:34.000Z')
    assert.strictEqual(result.incident.evidence_ids.length, 4)
    assert.strictEqual(result.incident.status, 'PENDING_APPROVAL')
  })
})
