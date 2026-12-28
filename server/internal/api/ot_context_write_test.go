package api

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/server/internal/db"
)

func TestOTContextWriteRoutes_ApprovalAuditAndIsolation(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	tenantA := "tenant-p74-a-" + uuid.NewString()[:8]
	assetID := uuid.NewString()
	zoneID := uuid.NewString()
	conduitID := uuid.NewString()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	assetID, err = db.ResolveOrCreateOTAssetTx(ctx, tx, tenantA, "10.10.0.5", time.Now().UTC())
	if err != nil {
		t.Fatalf("seed asset: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO ot_zones (zone_id, tenant_id, name, security_level) VALUES ($1, $2, 'cell-1', 'SL-2')`, zoneID, tenantA); err != nil {
		t.Fatalf("seed zone: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO ot_conduits (conduit_id, tenant_id, src_zone_id, dst_zone_id, protocol, authorization_status, context_version) SELECT $1, $2, $3, $3, 'modbus', 'OBSERVED_UNAPPROVED', context_version FROM ot_context_versions LIMIT 1`, conduitID, tenantA, zoneID); err != nil {
		t.Fatalf("seed conduit: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/v1/ot/assets/approve", RequireOperatorPermission(db.PermAdminManage, HandleApproveOTAsset(pool)))
	mux.Handle("/v1/ot/conduits/review", RequireOperatorPermission(db.PermAdminManage, HandleReviewOTConduit(pool)))
	mux.Handle("/v1/ot/zones/assign", RequireOperatorPermission(db.PermAdminManage, HandleAssignOTZone(pool)))
	mux.Handle("/v1/ot/audit", RequireOperatorPermission(db.PermEventsRead, HandleListOTAudit(pool)))

	opA := &db.OperatorPrincipal{
		OperatorID:     "op-a",
		AllowedTenants: map[string]bool{tenantA: true},
		Permissions:    map[string]bool{db.PermEventsRead: true, db.PermAdminManage: true},
	}
	opB := &db.OperatorPrincipal{
		OperatorID:     "op-b",
		AllowedTenants: map[string]bool{"tenant-b": true},
		Permissions:    map[string]bool{db.PermEventsRead: true, db.PermAdminManage: true},
	}

	// 1. Cross-tenant approve denied -> 403
	reqCross := httptest.NewRequest(http.MethodPost, "/v1/ot/assets/approve?tenant_id="+tenantA, bytes.NewBufferString(`{"asset_id":"`+assetID+`","asset_type":"PLC","reason":"test"}`))
	reqCross = reqCross.WithContext(WithOperatorPrincipal(reqCross.Context(), opB))
	recCross := httptest.NewRecorder()
	mux.ServeHTTP(recCross, reqCross)
	if recCross.Code != http.StatusForbidden {
		t.Fatalf("expected 403 cross-tenant, got %d", recCross.Code)
	}

	// 2. Approve asset -> 200
	reqApp := httptest.NewRequest(http.MethodPost, "/v1/ot/assets/approve?tenant_id="+tenantA, bytes.NewBufferString(`{"asset_id":"`+assetID+`","asset_type":"PLC","reason":"verified"}`))
	reqApp = reqApp.WithContext(WithOperatorPrincipal(reqApp.Context(), opA))
	recApp := httptest.NewRecorder()
	mux.ServeHTTP(recApp, reqApp)
	if recApp.Code != http.StatusOK {
		t.Fatalf("approve asset: expected 200, got %d (%s)", recApp.Code, recApp.Body.String())
	}

	// 3. Review conduit -> 200
	reqCond := httptest.NewRequest(http.MethodPost, "/v1/ot/conduits/review?tenant_id="+tenantA, bytes.NewBufferString(`{"conduit_id":"`+conduitID+`","decision":"APPROVED","reason":"authorized"}`))
	reqCond = reqCond.WithContext(WithOperatorPrincipal(reqCond.Context(), opA))
	recCond := httptest.NewRecorder()
	mux.ServeHTTP(recCond, reqCond)
	if recCond.Code != http.StatusOK {
		t.Fatalf("review conduit: expected 200, got %d (%s)", recCond.Code, recCond.Body.String())
	}

	// 4. Assign zone -> 200
	reqZone := httptest.NewRequest(http.MethodPost, "/v1/ot/zones/assign?tenant_id="+tenantA, bytes.NewBufferString(`{"asset_id":"`+assetID+`","zone_id":"`+zoneID+`","reason":"cell-1"}`))
	reqZone = reqZone.WithContext(WithOperatorPrincipal(reqZone.Context(), opA))
	recZone := httptest.NewRecorder()
	mux.ServeHTTP(recZone, reqZone)
	if recZone.Code != http.StatusOK {
		t.Fatalf("assign zone: expected 200, got %d (%s)", recZone.Code, recZone.Body.String())
	}

	// 5. Audit retrieval -> 200
	reqAudit := httptest.NewRequest(http.MethodGet, "/v1/ot/audit?tenant_id="+tenantA, nil)
	reqAudit = reqAudit.WithContext(WithOperatorPrincipal(reqAudit.Context(), opA))
	recAudit := httptest.NewRecorder()
	mux.ServeHTTP(recAudit, reqAudit)
	if recAudit.Code != http.StatusOK {
		t.Fatalf("audit: expected 200, got %d", recAudit.Code)
	}
}
