package storage

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

type seqRangeRow struct {
	startSeq    uint64
	endSeq      uint64
	disposition string
}

func initProtoSeqRangeDB(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := db.Exec(`
		PRAGMA journal_mode=WAL;
		PRAGMA synchronous=NORMAL;
		CREATE TABLE IF NOT EXISTS proto_seq_ranges (
			tenant_id TEXT NOT NULL,
			device_id TEXT NOT NULL,
			stream_generation_id TEXT NOT NULL,
			start_seq INTEGER NOT NULL,
			end_seq INTEGER NOT NULL,
			disposition TEXT NOT NULL,
			PRIMARY KEY (tenant_id, device_id, stream_generation_id, start_seq)
		);
	`); err != nil {
		_ = db.Close()
		t.Fatalf("init proto_seq_ranges: %v", err)
	}
	return db
}

func upsertProtoSeq(ctx context.Context, db *sql.DB, tenant, device, gen string, seq uint64, disp string) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT start_seq, end_seq, disposition
		FROM proto_seq_ranges
		WHERE tenant_id=? AND device_id=? AND stream_generation_id=? AND end_seq >= ? AND start_seq <= ?
		ORDER BY start_seq ASC
	`, tenant, device, gen, func() uint64 {
		if seq > 0 {
			return seq - 1
		}
		return 0
	}(), seq+1)
	if err != nil {
		return err
	}
	var nearby []seqRangeRow
	for rows.Next() {
		var r seqRangeRow
		if err := rows.Scan(&r.startSeq, &r.endSeq, &r.disposition); err != nil {
			_ = rows.Close()
			return err
		}
		nearby = append(nearby, r)
	}
	_ = rows.Close()

	newStart, newEnd := seq, seq
	for _, r := range nearby {
		if r.startSeq <= seq && seq <= r.endSeq {
			if r.disposition == disp {
				return tx.Commit() // idempotent
			}
			// Split existing interval around seq
			if _, err := tx.ExecContext(ctx, `DELETE FROM proto_seq_ranges WHERE tenant_id=? AND device_id=? AND stream_generation_id=? AND start_seq=?`, tenant, device, gen, r.startSeq); err != nil {
				return err
			}
			if r.startSeq < seq {
				if _, err := tx.ExecContext(ctx, `INSERT INTO proto_seq_ranges VALUES (?,?,?,?,?,?)`, tenant, device, gen, r.startSeq, seq-1, r.disposition); err != nil {
					return err
				}
			}
			if seq < r.endSeq {
				if _, err := tx.ExecContext(ctx, `INSERT INTO proto_seq_ranges VALUES (?,?,?,?,?,?)`, tenant, device, gen, seq+1, r.endSeq, r.disposition); err != nil {
					return err
				}
			}
		}
	}
	// Merge with adjacent same-disposition intervals
	for _, r := range nearby {
		if r.disposition != disp {
			continue
		}
		if r.endSeq+1 == newStart {
			if _, err := tx.ExecContext(ctx, `DELETE FROM proto_seq_ranges WHERE tenant_id=? AND device_id=? AND stream_generation_id=? AND start_seq=?`, tenant, device, gen, r.startSeq); err != nil {
				return err
			}
			newStart = r.startSeq
		} else if newEnd+1 == r.startSeq {
			if _, err := tx.ExecContext(ctx, `DELETE FROM proto_seq_ranges WHERE tenant_id=? AND device_id=? AND stream_generation_id=? AND start_seq=?`, tenant, device, gen, r.startSeq); err != nil {
				return err
			}
			newEnd = r.endSeq
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO proto_seq_ranges VALUES (?,?,?,?,?,?)`, tenant, device, gen, newStart, newEnd, disp); err != nil {
		return err
	}
	return tx.Commit()
}

func lookupProtoSeq(ctx context.Context, db *sql.DB, tenant, device, gen string, seq uint64) (string, bool, error) {
	var disp string
	err := db.QueryRowContext(ctx, `
		SELECT disposition FROM proto_seq_ranges
		WHERE tenant_id=? AND device_id=? AND stream_generation_id=? AND start_seq <= ? AND end_seq >= ?
	`, tenant, device, gen, seq, seq).Scan(&disp)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	return disp, err == nil, err
}

func TestCompactSeqRangeProto_DifferentialAndRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "proto_seq.db")
	db := initProtoSeqRangeDB(t, dbPath)

	ref := make(map[uint64]string)
	ops := []struct {
		seq  uint64
		disp string
	}{
		{1, "PENDING_SCAN"}, {2, "PENDING_SCAN"}, {3, "PENDING_SCAN"},
		{5, "PENDING_SCAN"}, // gap at 4
		{2, "SCANNED"},      // middle split
		{1, "SCANNED"},      // adjacent merge [1..2]
		{3, "SCANNED"},      // adjacent merge [1..3]
		{2, "SCANNED"},      // idempotent duplicate
	}
	for _, op := range ops {
		if err := upsertProtoSeq(ctx, db, "t1", "d1", "g1", op.seq, op.disp); err != nil {
			t.Fatalf("upsert(%d, %s): %v", op.seq, op.disp, err)
		}
		ref[op.seq] = op.disp
	}
	_ = db.Close()

	// Reopen to verify crash/restart durability
	db2 := initProtoSeqRangeDB(t, dbPath)
	defer db2.Close()

	for s := uint64(1); s <= 6; s++ {
		got, ok, err := lookupProtoSeq(ctx, db2, "t1", "d1", "g1", s)
		if err != nil {
			t.Fatalf("lookup(%d): %v", s, err)
		}
		want, wantOK := ref[s]
		if ok != wantOK || got != want {
			t.Fatalf("seq %d: got (%q, %v), want (%q, %v)", s, got, ok, want, wantOK)
		}
	}
}

func TestCompactSeqRangeProto_RandomizedDifferential(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "proto_rand.db")
	db := initProtoSeqRangeDB(t, dbPath)
	defer db.Close()

	rng := rand.New(rand.NewSource(42))
	ref := make(map[string]string)
	tenants := []string{"t1", "t2"}
	devices := []string{"d1", "d2"}
	gens := []string{"g1", "g2"}
	disps := []string{"PENDING_SCAN", "SCANNED"}

	for i := 0; i < 200; i++ {
		ten := tenants[rng.Intn(len(tenants))]
		dev := devices[rng.Intn(len(devices))]
		gen := gens[rng.Intn(len(gens))]
		seq := uint64(rng.Intn(25) + 1)
		disp := disps[rng.Intn(len(disps))]
		if err := upsertProtoSeq(ctx, db, ten, dev, gen, seq, disp); err != nil {
			t.Fatalf("step %d upsert(%s,%s,%s,%d,%s): %v", i, ten, dev, gen, seq, disp, err)
		}
		ref[fmt.Sprintf("%s|%s|%s|%d", ten, dev, gen, seq)] = disp
	}

	for _, ten := range tenants {
		for _, dev := range devices {
			for _, gen := range gens {
				for seq := uint64(1); seq <= 25; seq++ {
					got, ok, err := lookupProtoSeq(ctx, db, ten, dev, gen, seq)
					if err != nil {
						t.Fatalf("lookup(%s,%s,%s,%d): %v", ten, dev, gen, seq, err)
					}
					want, wantOK := ref[fmt.Sprintf("%s|%s|%s|%d", ten, dev, gen, seq)]
					if ok != wantOK || got != want {
						t.Fatalf("seed=42 %s/%s/%s/%d: got (%q,%v), want (%q,%v)", ten, dev, gen, seq, got, ok, want, wantOK)
					}
				}
			}
		}
	}
}
