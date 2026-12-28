package otsensor

import (
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"redcyberfox/pkg/events"
)

// SensorMetrics tracks observable queue, storage, reader, and forwarder health.
type SensorMetrics struct {
	QueueCapacity       int64
	QueueDepth          atomic.Int64
	QueueHighWaterMark  atomic.Int64
	EnqueueAttempts     atomic.Int64
	EnqueueFailures     atomic.Int64
	QueueFullEvents     atomic.Int64
	SQLitePersistOK     atomic.Int64
	SQLitePersistErrors atomic.Int64
	ZeekOffset          atomic.Int64
	ZeekRejected        atomic.Int64
	SuricataOffset      atomic.Int64
	SuricataRejected    atomic.Int64
}

// MetricsSnapshot is a point-in-time copy of SensorMetrics.
type MetricsSnapshot struct {
	Timestamp           time.Time `json:"timestamp"`
	QueueCapacity       int64     `json:"queue_capacity"`
	QueueDepth          int64     `json:"queue_depth"`
	QueueHighWaterMark  int64     `json:"queue_high_water_mark"`
	EnqueueAttempts     int64     `json:"enqueue_attempts"`
	EnqueueFailures     int64     `json:"enqueue_failures"`
	QueueFullEvents     int64     `json:"queue_full_events"`
	SQLitePersistOK     int64     `json:"sqlite_persist_ok"`
	SQLitePersistErrors int64     `json:"sqlite_persist_errors"`
	ZeekOffset          int64     `json:"zeek_offset"`
	ZeekRejected        int64     `json:"zeek_rejected"`
	SuricataOffset      int64     `json:"suricata_offset"`
	SuricataRejected    int64     `json:"suricata_rejected"`
}

func (m *SensorMetrics) RecordEnqueue(ok bool, queueFull bool, depth int64) {
	m.EnqueueAttempts.Add(1)
	if !ok {
		m.EnqueueFailures.Add(1)
	}
	if queueFull {
		m.QueueFullEvents.Add(1)
	}
	m.QueueDepth.Store(depth)
	for {
		hwm := m.QueueHighWaterMark.Load()
		if depth <= hwm || m.QueueHighWaterMark.CompareAndSwap(hwm, depth) {
			break
		}
	}
}

func (m *SensorMetrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		Timestamp:           time.Now().UTC(),
		QueueCapacity:       m.QueueCapacity,
		QueueDepth:          m.QueueDepth.Load(),
		QueueHighWaterMark:  m.QueueHighWaterMark.Load(),
		EnqueueAttempts:     m.EnqueueAttempts.Load(),
		EnqueueFailures:     m.EnqueueFailures.Load(),
		QueueFullEvents:     m.QueueFullEvents.Load(),
		SQLitePersistOK:     m.SQLitePersistOK.Load(),
		SQLitePersistErrors: m.SQLitePersistErrors.Load(),
		ZeekOffset:          m.ZeekOffset.Load(),
		ZeekRejected:        m.ZeekRejected.Load(),
		SuricataOffset:      m.SuricataOffset.Load(),
		SuricataRejected:    m.SuricataRejected.Load(),
	}
}

// BuildHealthEvent constructs a canonical sensor.health event from a MetricsSnapshot.
func BuildHealthEvent(sensorID, tenantID, siteID string, snap MetricsSnapshot) events.CanonicalEvent {
	sev := "INFO"
	if snap.SQLitePersistErrors > 0 || snap.QueueFullEvents > 0 {
		sev = "WARNING"
	}
	return events.CanonicalEvent{
		SchemaVersion: "1.0.0",
		EventID:       uuid.New().String(),
		TenantID:      tenantID,
		SiteID:        siteID,
		OccurredAt:    snap.Timestamp,
		Source:        "otsensor",
		Category:      "sensor.health",
		Action:        "heartbeat",
		Severity:      sev,
		Metadata: map[string]any{
			"sensor_id":             sensorID,
			"queue_depth":           snap.QueueDepth,
			"queue_high_water_mark": snap.QueueHighWaterMark,
			"queue_full_events":     snap.QueueFullEvents,
			"sqlite_persist_ok":     snap.SQLitePersistOK,
			"sqlite_persist_errors": snap.SQLitePersistErrors,
			"zeek_offset":           snap.ZeekOffset,
			"suricata_offset":       snap.SuricataOffset,
		},
	}
}
