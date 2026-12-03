package detection

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func statSQLiteFiles(dbPath string) (dbSz, walSz, shmSz int64) {
	if fi, err := os.Stat(dbPath); err == nil {
		dbSz = fi.Size()
	}
	if fi, err := os.Stat(dbPath + "-wal"); err == nil {
		walSz = fi.Size()
	}
	if fi, err := os.Stat(dbPath + "-shm"); err == nil {
		shmSz = fi.Size()
	}
	return
}

func makeRealisticMixedResult(i int) *ScanResult {
	res := &ScanResult{
		SourceEventID:  fmt.Sprintf("00000000-0000-4000-8000-%012d", i),
		TenantID:       "tenant-ot-site-01",
		TotalRules:     64,
		RulesEvaluated: 64,
		ScanDuration:   2 * time.Millisecond,
		Status:         StatusCompleteNoFindings,
	}
	// Realistic mixed workload:
	// - ~1% FAILED (explicit error JSON)
	// - ~2% PARTIAL (1% budget exceeded, 1% rule timeout)
	// - ~3% COMPLETE_WITH_FINDINGS
	// - ~94% COMPLETE_NO_FINDINGS
	switch {
	case i%100 == 0:
		res.Status = StatusFailed
		res.Errors = []string{"rule YARA-OT-01 evaluation error: failed to open artifact at /opt/plc/firmware.bin: permission denied"}
	case i%100 == 50:
		res.Status = StatusPartialBudgetExceeded
		res.RulesEvaluated = 40
		res.RulesSkipped = 24
		res.PartialReasons = []string{PartialReasonBudgetExceeded}
	case i%100 == 25:
		res.Status = StatusPartialRuleTimeout
		res.RulesTimedOut = 1
		res.PartialReasons = []string{PartialReasonRuleTimeout}
	case i%33 == 0:
		res.Status = StatusCompleteWithFindings
		res.FindingsCount = 1
	}
	return res
}

// BenchmarkPhase4_StorageRetention_StatusMixAndQueries benchmarks 20 eps x 2h (144,000 rows)
// across detection_scan_status using the production schema, StoreScanStatusSQL, and QueryScanStatusSQL,
// plus empirical storage comparisons for Option A (Stratified), Option B (Status-only rollups),
// and Option C (Hybrid retention).
func BenchmarkPhase4_StorageRetention_StatusMixAndQueries(b *testing.B) {
	ctx := context.Background()
	tmpDir := b.TempDir()
	dbPath := filepath.Join(tmpDir, "status_mix_2h.db")

	st := storage.NewSQLiteStorage(dbPath, filepath.Join(tmpDir, "id.json"), 50*1024*1024)
	if err := st.Init(ctx); err != nil {
		b.Fatalf("Init failed: %v", err)
	}
	defer st.Close()
	db := st.GetDB()

	db0, wal0, shm0 := statSQLiteFiles(dbPath)
	b.Logf("STATUS_ONLY INITIAL: db=%d wal=%d shm=%d total=%d", db0, wal0, shm0, db0+wal0+shm0)

	const totalRows = 144000 // 20 eps * 7200s
	counts := make(map[ScanStatus]int)

	start := time.Now()
	for i := 1; i <= totalRows; i++ {
		res := makeRealisticMixedResult(i)
		counts[res.Status]++
		if err := StoreScanStatusSQL(ctx, db, res); err != nil {
			b.Fatalf("StoreScanStatusSQL failed at %d: %v", i, err)
		}
		if i%36000 == 0 {
			d, w, s := statSQLiteFiles(dbPath)
			b.Logf("STATUS_ONLY %dm (%d rows, elapsed=%v): db=%d wal=%d shm=%d total=%d",
				(i/20)/60, i, time.Since(start), d, w, s, d+w+s)
		}
	}

	dPre, wPre, sPre := statSQLiteFiles(dbPath)
	b.Logf("STATUS_ONLY PRE_CKPT: db=%d wal=%d shm=%d total=%d MB/hr=%.2f grossB/row=%.2f",
		dPre, wPre, sPre, dPre+wPre+sPre, float64(dPre+wPre+sPre)/(2.0*1e6), float64(dPre+wPre+sPre)/float64(totalRows))

	var busy, logFrames, ckpt int
	_ = db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE);").Scan(&busy, &logFrames, &ckpt)
	dPas, wPas, sPas := statSQLiteFiles(dbPath)
	b.Logf("STATUS_ONLY POST_PASSIVE: busy=%d log=%d ckpt=%d db=%d wal=%d shm=%d total=%d",
		busy, logFrames, ckpt, dPas, wPas, sPas, dPas+wPas+sPas)

	_ = db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&busy, &logFrames, &ckpt)
	dTrn, wTrn, sTrn := statSQLiteFiles(dbPath)
	b.Logf("STATUS_ONLY POST_TRUNCATE: busy=%d log=%d ckpt=%d db=%d wal=%d shm=%d total=%d MB/hr=%.2f netB/row=%.2f",
		busy, logFrames, ckpt, dTrn, wTrn, sTrn, dTrn+wTrn+sTrn, float64(dTrn-db0)/(2.0*1e6), float64(dTrn-db0)/float64(totalRows))

	b.Logf("ROW_COUNTS COMPLETE_NO_FINDINGS=%d COMPLETE_WITH_FINDINGS=%d PARTIAL_BUDGET=%d PARTIAL_TIMEOUT=%d FAILED=%d",
		counts[StatusCompleteNoFindings], counts[StatusCompleteWithFindings],
		counts[StatusPartialBudgetExceeded], counts[StatusPartialRuleTimeout], counts[StatusFailed])

	// Query latencies (recent vs historical point lookup via UNIQUE index, plus filtered status scan)
	qStart := time.Now()
	const queryIters = 1000
	for i := 0; i < queryIters; i++ {
		if _, err := QueryScanStatusSQL(ctx, db, "tenant-ot-site-01", fmt.Sprintf("00000000-0000-4000-8000-%012d", totalRows-(i%50))); err != nil {
			b.Fatal(err)
		}
	}
	recentAvg := time.Since(qStart) / queryIters

	qStart = time.Now()
	for i := 0; i < queryIters; i++ {
		if _, err := QueryScanStatusSQL(ctx, db, "tenant-ot-site-01", fmt.Sprintf("00000000-0000-4000-8000-%012d", 1+(i%50))); err != nil {
			b.Fatal(err)
		}
	}
	histAvg := time.Since(qStart) / queryIters

	qStart = time.Now()
	var nonCleanCount int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM detection_scan_status WHERE scan_status != 'COMPLETE_NO_FINDINGS'").Scan(&nonCleanCount); err != nil {
		b.Fatal(err)
	}
	fullScanNonCleanDur := time.Since(qStart)

	qStart = time.Now()
	var recentWindowCount int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM detection_scan_status WHERE created_at >= datetime('now', '-1 hour')").Scan(&recentWindowCount); err != nil {
		b.Fatal(err)
	}
	fullScanTimeDur := time.Since(qStart)

	b.Logf("QUERY_LATENCY: recent_point_avg=%v hist_point_avg=%v non_clean_full_scan=%v (rows=%d) time_range_full_scan=%v (rows=%d)",
		recentAvg, histAvg, fullScanNonCleanDur, nonCleanCount, fullScanTimeDur, recentWindowCount)

	// Measure Option A, Option B, Option C equivalent SQLite database sizes for the EXACT same 144k mixed stream.
	measurePolicyDB := func(label string, keepCleanWindow int, rollupBuckets int, separateProtected bool) {
		pPath := filepath.Join(tmpDir, label+".db")
		pst := storage.NewSQLiteStorage(pPath, filepath.Join(tmpDir, label+"_id.json"), 50*1024*1024)
		if err := pst.Init(ctx); err != nil {
			b.Fatal(err)
		}
		defer pst.Close()
		pdb := pst.GetDB()
		_ = EnsureScanStatusSchema(ctx, pdb)
		if _, err := pdb.ExecContext(ctx, `
			CREATE TABLE IF NOT EXISTS status_rollups (
				bucket_id TEXT PRIMARY KEY,
				tenant_id TEXT NOT NULL,
				bucket_start DATETIME NOT NULL,
				bucket_end DATETIME NOT NULL,
				clean_count INTEGER NOT NULL,
				findings_events INTEGER NOT NULL,
				partial_count INTEGER NOT NULL,
				failed_count INTEGER NOT NULL
			);
			CREATE TABLE IF NOT EXISTS protected_status_evidence (
				status_id TEXT PRIMARY KEY,
				source_event_id TEXT NOT NULL,
				tenant_id TEXT NOT NULL,
				scan_status TEXT NOT NULL,
				total_rules INTEGER NOT NULL,
				rules_evaluated INTEGER NOT NULL,
				rules_skipped INTEGER NOT NULL,
				rules_timed_out INTEGER NOT NULL,
				findings_count INTEGER NOT NULL,
				partial_reasons TEXT NOT NULL,
				errors TEXT NOT NULL,
				duration_ms INTEGER NOT NULL,
				created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
				UNIQUE(tenant_id, source_event_id)
			);
		`); err != nil {
			b.Fatal(err)
		}

		tx, err := pdb.BeginTx(ctx, nil)
		if err != nil {
			b.Fatal(err)
		}
		stmtMain, err := tx.PrepareContext(ctx, `
			INSERT INTO detection_scan_status (
				status_id, source_event_id, tenant_id, scan_status,
				total_rules, rules_evaluated, rules_skipped, rules_timed_out,
				findings_count, partial_reasons, errors, duration_ms
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`)
		if err != nil {
			b.Fatal(err)
		}
		stmtProt, err := tx.PrepareContext(ctx, `
			INSERT INTO protected_status_evidence (
				status_id, source_event_id, tenant_id, scan_status,
				total_rules, rules_evaluated, rules_skipped, rules_timed_out,
				findings_count, partial_reasons, errors, duration_ms
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`)
		if err != nil {
			b.Fatal(err)
		}

		keptClean := 0
		keptNonClean := 0
		for i := 1; i <= totalRows; i++ {
			res := makeRealisticMixedResult(i)
			statusID := DeterministicScanStatusID(res.TenantID, res.SourceEventID)
			if res.Status == StatusCompleteNoFindings {
				if i <= totalRows-keepCleanWindow {
					continue // rolled up
				}
				keptClean++
				if _, err := stmtMain.ExecContext(ctx, statusID, res.SourceEventID, res.TenantID, string(res.Status),
					res.TotalRules, res.RulesEvaluated, res.RulesSkipped, res.RulesTimedOut,
					res.FindingsCount, "[]", "[]", 2); err != nil {
					b.Fatal(err)
				}
			} else {
				keptNonClean++
				targetStmt := stmtMain
				if separateProtected {
					targetStmt = stmtProt
				}
				pr := "[]"
				if len(res.PartialReasons) > 0 {
					pr = `["` + res.PartialReasons[0] + `"]`
				}
				er := "[]"
				if len(res.Errors) > 0 {
					er = `["` + res.Errors[0] + `"]`
				}
				if _, err := targetStmt.ExecContext(ctx, statusID, res.SourceEventID, res.TenantID, string(res.Status),
					res.TotalRules, res.RulesEvaluated, res.RulesSkipped, res.RulesTimedOut,
					res.FindingsCount, pr, er, 2); err != nil {
					b.Fatal(err)
				}
			}
		}
		stmtMain.Close()
		stmtProt.Close()
		for m := 0; m < rollupBuckets; m++ {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO status_rollups (bucket_id, tenant_id, bucket_start, bucket_end, clean_count, findings_events, partial_count, failed_count)
				VALUES (?, 'tenant-ot-site-01', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, 1128, 36, 24, 12)
			`, fmt.Sprintf("bkt-%04d", m)); err != nil {
				b.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
		_ = pdb.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&busy, &logFrames, &ckpt)
		md, mw, ms := statSQLiteFiles(pPath)
		b.Logf("POLICY_%s: keepClean=%d keepNonClean=%d rollups=%d db=%d wal=%d shm=%d total=%d MB/2h=%.2f MB/hr=%.2f",
			label, keptClean, keptNonClean, rollupBuckets, md, mw, ms, md+mw+ms, float64(md+mw+ms)/1e6, float64(md+mw+ms)/(2.0*1e6))
	}

	// 120 buckets = 1-minute rollup buckets over 2 hours.
	// Option A: retain last 15 min (18,000 clean) + all non-clean + 120 rollup buckets
	measurePolicyDB("OPTION_A_STRATIFIED_15M", 18000, 120, false)
	// Option B: 0 individual clean rows + all non-clean + 120 rollup buckets
	measurePolicyDB("OPTION_B_ROLLUPS_ONLY", 0, 120, false)
	// Option C: last 5 min clean (6,000 rows in ring) + separate protected evidence + 120 rollup buckets
	measurePolicyDB("OPTION_C_HYBRID_5M", 6000, 120, true)
}

// BenchmarkPhase4_StorageCombined_20EPS_2HourSimulation measures combined SQLite growth
// (CanonicalEvents + derived findings + detection_scan_status) over 144,000 events (20 eps x 2h),
// comparing unbounded growth rate against the 50 MiB soft quota saturation point.
func BenchmarkPhase4_StorageCombined_20EPS_2HourSimulation(b *testing.B) {
	ctx := context.Background()
	tmpDir := b.TempDir()

	// Part 1: Unconstrained quota (512 MiB) to measure true combined 2h footprint before pruning
	unboundedPath := filepath.Join(tmpDir, "combined_2h_unbounded.db")
	st := storage.NewSQLiteStorage(unboundedPath, filepath.Join(tmpDir, "id1.json"), 512*1024*1024)
	if err := st.Init(ctx); err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	db := st.GetDB()
	if err := EnsureScanStatusSchema(ctx, db); err != nil {
		b.Fatal(err)
	}

	eng := NewEngine(st, nil) // reuse createFinding shape
	dummyRule := &RealIOCExecRule{}
	baseTime := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)

	db0, w0, s0 := statSQLiteFiles(unboundedPath)
	b.Logf("COMBINED_UNBOUNDED INITIAL: db=%d wal=%d shm=%d total=%d", db0, w0, s0, db0+w0+s0)

	const totalEvents = 144000 // 20 eps * 7200s
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		b.Fatal(err)
	}
	stmtEv, err := tx.PrepareContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'dev-ot-01', ?, ?, ?, 'PENDING')`)
	if err != nil {
		b.Fatal(err)
	}
	stmtSt, err := tx.PrepareContext(ctx, `
		INSERT INTO detection_scan_status (
			status_id, source_event_id, tenant_id, scan_status,
			total_rules, rules_evaluated, rules_skipped, rules_timed_out,
			findings_count, partial_reasons, errors, duration_ms
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		b.Fatal(err)
	}

	seqNo := int64(1)
	findingsInserted := 0
	for i := 1; i <= totalEvents; i++ {
		evID := fmt.Sprintf("11111111-1111-4111-8111-%012d", i)
		res := makeRealisticMixedResult(i)
		res.SourceEventID = evID

		ev := &events.CanonicalEvent{
			EventID:       evID,
			TenantID:      "tenant-ot-site-01",
			SiteID:        "site-rural-sub-01",
			AssetID:       "asset-hmi-01",
			SensorID:      "sensor-proc-01",
			SeqNo:         seqNo,
			OccurredAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			ReceivedAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			Source:        "process_collector",
			Category:      "process",
			Severity:      "INFO",
			Metadata:      map[string]interface{}{"executable_path": "/usr/bin/plc_poller", "pid": i},
			SchemaVersion: events.CurrentSchemaVersion,
		}
		if res.Status == StatusCompleteWithFindings {
			ev.Metadata["executable_path"] = "/opt/malicious/bin/miner"
		}
		rawEv, err := ev.Serialize()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := stmtEv.ExecContext(ctx, ev.EventID, seqNo, ev.Severity, string(rawEv)); err != nil {
			b.Fatal(err)
		}
		seqNo++

		if res.Status == StatusCompleteWithFindings {
			f, err := eng.createFinding(ev, dummyRule)
			if err != nil {
				b.Fatal(err)
			}
			f.SeqNo = seqNo
			rawF, err := f.Serialize()
			if err != nil {
				b.Fatal(err)
			}
			if _, err := stmtEv.ExecContext(ctx, f.EventID, seqNo, f.Severity, string(rawF)); err != nil {
				b.Fatal(err)
			}
			seqNo++
			findingsInserted++
		}

		pr := "[]"
		if len(res.PartialReasons) > 0 {
			pr = `["` + res.PartialReasons[0] + `"]`
		}
		er := "[]"
		if len(res.Errors) > 0 {
			er = `["` + res.Errors[0] + `"]`
		}
		if _, err := stmtSt.ExecContext(ctx, DeterministicScanStatusID(res.TenantID, res.SourceEventID), res.SourceEventID, res.TenantID, string(res.Status),
			res.TotalRules, res.RulesEvaluated, res.RulesSkipped, res.RulesTimedOut,
			res.FindingsCount, pr, er, 2); err != nil {
			b.Fatal(err)
		}

		if i%36000 == 0 {
			// Commit periodically so WAL/DB page growth reflects 30m increments cleanly
			stmtEv.Close()
			stmtSt.Close()
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			d, w, s := statSQLiteFiles(unboundedPath)
			b.Logf("COMBINED_UNBOUNDED %dm (src=%d findings=%d): db=%d wal=%d shm=%d total=%d MB=%.2f",
				(i/20)/60, i, findingsInserted, d, w, s, d+w+s, float64(d+w+s)/1e6)
			if i < totalEvents {
				tx, err = db.BeginTx(ctx, nil)
				if err != nil {
					b.Fatal(err)
				}
				stmtEv, _ = tx.PrepareContext(ctx, `INSERT INTO events (event_id, device_id, seq_no, severity, payload, state) VALUES (?, 'dev-ot-01', ?, ?, ?, 'PENDING')`)
				stmtSt, _ = tx.PrepareContext(ctx, `
					INSERT INTO detection_scan_status (
						status_id, source_event_id, tenant_id, scan_status,
						total_rules, rules_evaluated, rules_skipped, rules_timed_out,
						findings_count, partial_reasons, errors, duration_ms
					) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				`)
			}
		}
	}

	var busy, logF, ckpt int
	_ = db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(PASSIVE);").Scan(&busy, &logF, &ckpt)
	dp, wp, sp := statSQLiteFiles(unboundedPath)
	b.Logf("COMBINED_UNBOUNDED POST_PASSIVE: db=%d wal=%d shm=%d total=%d MB/hr=%.2f",
		dp, wp, sp, dp+wp+sp, float64(dp+wp+sp)/(2.0*1e6))

	_ = db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE);").Scan(&busy, &logF, &ckpt)
	dt, wt, stSz := statSQLiteFiles(unboundedPath)
	b.Logf("COMBINED_UNBOUNDED POST_TRUNCATE: db=%d wal=%d shm=%d total=%d netMB/2h=%.2f netMB/hr=%.2f",
		dt, wt, stSz, dt+wt+stSz, float64(dt-db0)/1e6, float64(dt-db0)/(2.0*1e6))

	// Measure separate table page footprint with SQLite dbstat if enabled (best effort log)
	var evBytes, stBytes int64
	errEv := db.QueryRowContext(ctx, "SELECT SUM(pgsize) FROM dbstat WHERE name IN ('events','sqlite_autoindex_events_1')").Scan(&evBytes)
	errSt := db.QueryRowContext(ctx, "SELECT SUM(pgsize) FROM dbstat WHERE name LIKE '%detection_scan_status%' OR name LIKE 'sqlite_autoindex_detection_scan_status%'").Scan(&stBytes)
	if errEv == nil && errSt == nil {
		b.Logf("TABLE_PAGE_BREAKDOWN: events_plus_index=%d B (%.2f MB) status_plus_index=%d B (%.2f MB)",
			evBytes, float64(evBytes)/1e6, stBytes, float64(stBytes)/1e6)
	}

	// Part 2: Measure actual production SQLiteStorage.Store() + StoreScanStatusSQL() under 50 MiB quota
	// until first STORAGE_EMERGENCY or first INFO pruning event occurs.
	quotaPath := filepath.Join(tmpDir, "combined_50mib_quota.db")
	qst := storage.NewSQLiteStorage(quotaPath, filepath.Join(tmpDir, "id2.json"), 50*1024*1024)
	if err := qst.Init(ctx); err != nil {
		b.Fatal(err)
	}
	defer qst.Close()
	qdb := qst.GetDB()
	if err := EnsureScanStatusSchema(ctx, qdb); err != nil {
		b.Fatal(err)
	}

	const maxStoreProbe = 80000
	firstPruneAt := 0
	var emergencyAt int
	var droppedSoFar int64
	for i := 1; i <= maxStoreProbe; i++ {
		evID := fmt.Sprintf("22222222-2222-4222-8222-%012d", i)
		res := makeRealisticMixedResult(i)
		res.SourceEventID = evID
		ev := &events.CanonicalEvent{
			EventID:       evID,
			TenantID:      "tenant-ot-site-01",
			SiteID:        "site-rural-sub-01",
			AssetID:       "asset-hmi-01",
			SensorID:      "sensor-proc-01",
			OccurredAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			ReceivedAt:    baseTime.Add(time.Duration(i*50) * time.Millisecond),
			Source:        "process_collector",
			Category:      "process",
			Severity:      "INFO",
			Metadata:      map[string]interface{}{"executable_path": "/usr/bin/plc_poller", "pid": i, "pad": strings.Repeat("a", 64)},
			SchemaVersion: events.CurrentSchemaVersion,
		}
		if err := qst.Store(ctx, ev); err != nil {
			emergencyAt = i
			b.Logf("QUOTA_50MIB STORAGE_EMERGENCY at src=%d (%.1f min @ 20eps): %v", i, float64(i)/(20.0*60.0), err)
			break
		}
		if err := StoreScanStatusSQL(ctx, qdb, res); err != nil {
			b.Fatal(err)
		}
		if firstPruneAt == 0 && i%500 == 0 {
			_ = qdb.QueryRowContext(ctx, "SELECT dropped_total FROM agent_state WHERE id = 1").Scan(&droppedSoFar)
			if droppedSoFar > 0 {
				firstPruneAt = i
				qd, qw, qs := statSQLiteFiles(quotaPath)
				b.Logf("QUOTA_50MIB FIRST_PRUNING_OBSERVED at src=%d (%.1f min @ 20eps): dropped=%d db=%d wal=%d shm=%d total=%d",
					i, float64(i)/(20.0*60.0), droppedSoFar, qd, qw, qs, qd+qw+qs)
				break
			}
		}
	}
	var finalEvCount, finalStCount int
	var droppedFinal, qPages, qFreelist int64
	var pressureState sql.NullString
	_ = qdb.QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&finalEvCount)
	_ = qdb.QueryRowContext(ctx, "SELECT COUNT(*) FROM detection_scan_status").Scan(&finalStCount)
	_ = qdb.QueryRowContext(ctx, "SELECT dropped_total, storage_pressure_state FROM agent_state WHERE id = 1").Scan(&droppedFinal, &pressureState)
	_ = qdb.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&qPages)
	_ = qdb.QueryRowContext(ctx, "PRAGMA freelist_count;").Scan(&qFreelist)
	qd, qw, qs := statSQLiteFiles(quotaPath)
	b.Logf("QUOTA_50MIB FINAL: firstPruneAt=%d emergencyAt=%d events=%d statuses=%d dropped=%d pressure=%s db=%d wal=%d shm=%d total=%d pages=%d freelist=%d",
		firstPruneAt, emergencyAt, finalEvCount, finalStCount, droppedFinal, pressureState.String, qd, qw, qs, qd+qw+qs, qPages, qFreelist)
}
