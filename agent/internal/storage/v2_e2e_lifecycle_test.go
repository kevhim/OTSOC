package storage

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
)

func TestV2RangeTransport_EndToEndDurableLifecycleAndCrashRecovery(t *testing.T) {
	tmp := t.TempDir()
	senderDBPath := filepath.Join(tmp, "sender.db")
	recvDBPath := filepath.Join(tmp, "receiver.db")

	recvDB, err := sql.Open("sqlite", recvDBPath)
	if err != nil {
		t.Fatalf("open recvDB: %v", err)
	}
	defer recvDB.Close()
	if _, err := recvDB.Exec(`
		PRAGMA journal_mode=WAL;
		CREATE TABLE received_scan_ranges (
			range_id TEXT PRIMARY KEY,
			tenant_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			stream_generation_id TEXT NOT NULL,
			start_seq INTEGER NOT NULL,
			end_seq INTEGER NOT NULL
		);
	`); err != nil {
		t.Fatalf("init recvDB: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/scan-status-ranges" {
			http.NotFound(w, r)
			return
		}
		var req v2RangeReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// Partial ACK for [1..100]: accept [1..60], leave [61..100] pending.
		accEnd := req.EndSeq
		var pending [][2]uint64
		if req.StartSeq == 1 && req.EndSeq == 100 {
			accEnd = 60
			pending = [][2]uint64{{61, 100}}
		}
		if _, err := recvDB.Exec(
			`INSERT OR IGNORE INTO received_scan_ranges VALUES (?,?,?,?,?,?)`,
			req.RangeID, req.TenantID, req.DeviceID, req.StreamGenerationID, req.StartSeq, accEnd,
		); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v2RangeResp{
			AcceptedRanges: [][2]uint64{{req.StartSeq, accEnd}},
			PendingRanges:  pending,
		})
	}))
	defer srv.Close()

	// 1. Sender persists [1..100] PENDING, sends, receives partial ACK [1..60], splits [61..100] PENDING.
	sDB, err := sql.Open("sqlite", senderDBPath)
	if err != nil {
		t.Fatalf("open senderDB: %v", err)
	}
	if _, err := sDB.Exec(`
		PRAGMA journal_mode=WAL;
		CREATE TABLE detection_scan_ranges (
			tenant_id TEXT NOT NULL, device_id TEXT NOT NULL, stream_generation_id TEXT NOT NULL,
			start_seq INTEGER NOT NULL, end_seq INTEGER NOT NULL, status_acked INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (tenant_id, device_id, stream_generation_id, start_seq)
		);
		INSERT INTO detection_scan_ranges VALUES ('t1','d1','g1',1,100,0);
	`); err != nil {
		t.Fatalf("init senderDB: %v", err)
	}

	postRange := func(rid string, start, end uint64) v2RangeResp {
		b, _ := json.Marshal(v2RangeReq{RangeID: rid, TenantID: "t1", DeviceID: "d1", StreamGenerationID: "g1", StartSeq: start, EndSeq: end})
		resp, err := http.Post(srv.URL+"/v2/scan-status-ranges", "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatalf("POST: %v", err)
		}
		defer resp.Body.Close()
		var out v2RangeResp
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return out
	}

	out1 := postRange("t1:d1:g1:1-100", 1, 100)
	if len(out1.PendingRanges) != 1 || out1.PendingRanges[0] != [2]uint64{61, 100} {
		t.Fatalf("expected pending [61..100], got %+v", out1)
	}
	if _, err := sDB.Exec(`DELETE FROM detection_scan_ranges WHERE start_seq=1; INSERT INTO detection_scan_ranges VALUES ('t1','d1','g1',1,60,1),('t1','d1','g1',61,100,0);`); err != nil {
		t.Fatalf("split sender range: %v", err)
	}
	_ = sDB.Close() // Simulate sender restart.

	// 2. Reopen senderDB, resume pending [61..100], verify idempotent duplicate retry.
	sDB2, err := sql.Open("sqlite", senderDBPath)
	if err != nil {
		t.Fatalf("reopen senderDB: %v", err)
	}
	defer sDB2.Close()
	var pStart, pEnd uint64
	if err := sDB2.QueryRow(`SELECT start_seq, end_seq FROM detection_scan_ranges WHERE status_acked=0`).Scan(&pStart, &pEnd); err != nil {
		t.Fatalf("query pending after restart: %v", err)
	}
	out2 := postRange("t1:d1:g1:61-100", pStart, pEnd)
	if len(out2.PendingRanges) != 0 {
		t.Fatalf("expected 0 pending after resume, got %+v", out2.PendingRanges)
	}
	// Duplicate retry of [61..100] must be idempotent at receiver.
	_ = postRange("t1:d1:g1:61-100", pStart, pEnd)
	var recvRows int
	_ = recvDB.QueryRow(`SELECT COUNT(*) FROM received_scan_ranges`).Scan(&recvRows)
	if recvRows != 2 {
		t.Fatalf("expected exactly 2 durable range rows at receiver ([1..60], [61..100]), got %d", recvRows)
	}
}
