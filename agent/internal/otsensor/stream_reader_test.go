package otsensor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func TestStreamLogOnce_CheckpointsPartialRotationAndSQLite(t *testing.T) {
	dir := t.TempDir()
	zeekLog := filepath.Join(dir, "conn.log")
	zeekCP := filepath.Join(dir, "zeek.cp.json")
	suriLog := filepath.Join(dir, "eve.json")
	suriCP := filepath.Join(dir, "suricata.cp.json")

	store := storage.NewSQLiteStorage(filepath.Join(dir, "sensor.db"), "sensor-1", 50*1024*1024)
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("store.Init: %v", err)
	}
	defer store.Close()

	// 1. Write 1 complete Zeek line + 1 partial line
	line1 := `{"ts":1700000000.5,"uid":"C1","id.orig_h":"172.28.20.20","id.orig_p":45000,"id.resp_h":"172.28.20.10","id.resp_p":5020,"proto":"tcp","service":"modbus","conn_state":"SF"}` + "\n"
	partial := `{"ts":1700000001.5,"uid":"C2"`
	if err := os.WriteFile(zeekLog, []byte(line1+partial), 0o600); err != nil {
		t.Fatal(err)
	}

	var stored []events.CanonicalEvent
	cp, err := StreamLogOnce(zeekLog, zeekCP, "zeek", "sensor-1", "ot-tenant", "ot-site", func(ev events.CanonicalEvent) error {
		if err := store.Store(context.Background(), &ev); err != nil {
			return err
		}
		stored = append(stored, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("StreamLogOnce zeek failed: %v", err)
	}
	if len(stored) != 1 || cp.Offset != int64(len(line1)) {
		t.Fatalf("expected 1 event and offset=%d, got len=%d offset=%d", len(line1), len(stored), cp.Offset)
	}
	if !stored[0].OccurredAt.Equal(time.Unix(1700000000, 500000000).UTC()) {
		t.Fatalf("unexpected OccurredAt: %v", stored[0].OccurredAt)
	}

	// 2. Complete the partial line + append malformed line
	rest := `,"id.orig_h":"172.28.20.20","id.orig_p":45001,"id.resp_h":"172.28.20.10","id.resp_p":5020,"proto":"tcp","service":"modbus","conn_state":"SF"}` + "\n"
	bad := `{"ts":"not-a-number"}` + "\n"
	f, err := os.OpenFile(zeekLog, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(rest + bad)
	f.Close()

	cp, err = StreamLogOnce(zeekLog, zeekCP, "zeek", "sensor-1", "ot-tenant", "ot-site", func(ev events.CanonicalEvent) error {
		stored = append(stored, ev)
		return store.Store(context.Background(), &ev)
	})
	if err != nil || len(stored) != 2 || cp.Rejected != 1 {
		t.Fatalf("expected 2 total events and 1 rejected, got len=%d rejected=%d err=%v", len(stored), cp.Rejected, err)
	}

	// 3. Suricata both timezone formats (+0000 and +00:00) + invalid timestamp rejection
	eveLines := `{"timestamp":"2026-12-27T06:13:00.000000+0000","event_type":"flow","flow_id":1,"src_ip":"172.28.20.20","src_port":45000,"dest_ip":"172.28.20.10","dest_port":5020,"proto":"TCP","app_proto":"modbus"}` + "\n" +
		`{"timestamp":"2026-12-27T06:13:01.000000+00:00","event_type":"alert","flow_id":2,"src_ip":"172.28.20.20","src_port":45000,"dest_ip":"172.28.20.10","dest_port":5020,"proto":"TCP","alert":{"signature":"ET SCADA","signature_id":1001,"rev":1,"gid":1,"category":"ot","severity":1}}` + "\n" +
		`{"timestamp":"bad-ts","event_type":"flow","flow_id":3,"src_ip":"172.28.20.20","src_port":45000,"dest_ip":"172.28.20.10","dest_port":5020,"proto":"TCP"}` + "\n"
	if err := os.WriteFile(suriLog, []byte(eveLines), 0o600); err != nil {
		t.Fatal(err)
	}

	var suriStored []events.CanonicalEvent
	sCP, err := StreamLogOnce(suriLog, suriCP, "suricata", "sensor-1", "ot-tenant", "ot-site", func(ev events.CanonicalEvent) error {
		suriStored = append(suriStored, ev)
		return store.Store(context.Background(), &ev)
	})
	if err != nil || len(suriStored) != 2 || sCP.Rejected != 1 {
		t.Fatalf("expected 2 suricata events and 1 rejected, got len=%d rejected=%d err=%v", len(suriStored), sCP.Rejected, err)
	}
	if suriStored[1].Severity != "CRITICAL" {
		t.Fatalf("expected CRITICAL severity for suricata severity=1, got %q", suriStored[1].Severity)
	}

	// 4. Deterministic EventID on replay
	idA := DeterministicEventID("sensor-1", "zeek", "gen1", 0)
	idB := DeterministicEventID("sensor-1", "zeek", "gen1", 0)
	if idA != idB {
		t.Fatalf("expected deterministic EventID, got %s vs %s", idA, idB)
	}
}
