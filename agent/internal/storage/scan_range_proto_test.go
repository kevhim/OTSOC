package storage

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestCandidateB_ScanRangePartialACKAndGapProtection(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "cand_b.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE detection_scan_ranges (
			tenant_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			stream_generation_id TEXT NOT NULL,
			start_seq INTEGER NOT NULL,
			end_seq INTEGER NOT NULL,
			status_acked INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (tenant_id, device_id, stream_generation_id, start_seq)
		);
	`)
	if err != nil {
		t.Fatalf("create table: %v", err)
	}

	// 1. Gap protection: sequences 1-2 and 4-5 complete (3 pending) -> must remain 2 separate ranges.
	if _, err := db.Exec(`INSERT INTO detection_scan_ranges VALUES ('t1','d1','g1',1,2,0),('t1','d1','g1',4,5,0)`); err != nil {
		t.Fatalf("insert gap ranges: %v", err)
	}
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM detection_scan_ranges`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("expected 2 separate ranges around gap 3, got %d (err=%v)", cnt, err)
	}

	// 2. Partial out-of-order ACK on range 1-100: ACK 20-40 -> splits into [1-19 PENDING, 20-40 ACKED, 41-100 PENDING].
	if _, err := db.Exec(`DELETE FROM detection_scan_ranges; INSERT INTO detection_scan_ranges VALUES ('t1','d1','g1',1,100,0);`); err != nil {
		t.Fatalf("reset range 1-100: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(`DELETE FROM detection_scan_ranges WHERE start_seq=1 AND end_seq=100`); err != nil {
		t.Fatalf("delete 1-100: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO detection_scan_ranges VALUES ('t1','d1','g1',1,19,0),('t1','d1','g1',20,40,1),('t1','d1','g1',41,100,0)`); err != nil {
		t.Fatalf("insert split ranges: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	var ackedCount, pendingCount int
	_ = db.QueryRow(`SELECT COUNT(*) FROM detection_scan_ranges WHERE status_acked=1`).Scan(&ackedCount)
	_ = db.QueryRow(`SELECT COUNT(*) FROM detection_scan_ranges WHERE status_acked=0`).Scan(&pendingCount)
	if ackedCount != 1 || pendingCount != 2 {
		t.Fatalf("expected 1 acked and 2 pending split ranges, got acked=%d pending=%d", ackedCount, pendingCount)
	}
}
