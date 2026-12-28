package api

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/server/internal/db"
)

func decodeBoundedJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 64*1024)
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "request entity too large", http.StatusRequestEntityTooLarge)
			return false
		}
		http.Error(w, "invalid json", http.StatusBadRequest)
		return false
	}
	return true
}

func handleOTWriteErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, db.ErrOTResourceNotFound):
		http.Error(w, "not found", http.StatusNotFound)
	case errors.Is(err, db.ErrOTInvalidTransition):
		http.Error(w, "invalid request", http.StatusBadRequest)
	default:
		http.Error(w, "internal error", http.StatusInternalServerError)
	}
}

func HandleApproveOTAsset(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tenantID, ok := resolveOperatorTenant(w, r)
		if !ok {
			return
		}
		p, _ := OperatorPrincipalFromContext(r.Context())
		var req struct {
			AssetID   string `json:"asset_id"`
			AssetType string `json:"asset_type"`
			Reason    string `json:"reason"`
		}
		if !decodeBoundedJSON(w, r, &req) {
			return
		}
		if err := db.ApproveOTAssetClassification(r.Context(), pool, tenantID, p.OperatorID, req.AssetID, req.AssetType, req.Reason); err != nil {
			handleOTWriteErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "approved", "asset_id": req.AssetID, "asset_type": req.AssetType})
	}
}

func HandleReviewOTConduit(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tenantID, ok := resolveOperatorTenant(w, r)
		if !ok {
			return
		}
		p, _ := OperatorPrincipalFromContext(r.Context())
		r.Body = http.MaxBytesReader(w, r.Body, 64*1024)
		var req struct {
			ConduitID string `json:"conduit_id"`
			Decision  string `json:"decision"`
			Reason    string `json:"reason"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		if err := db.ReviewOTConduit(r.Context(), pool, tenantID, p.OperatorID, req.ConduitID, req.Decision, req.Reason); err != nil {
			handleOTWriteErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": req.Decision, "conduit_id": req.ConduitID})
	}
}

func HandleAssignOTZone(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tenantID, ok := resolveOperatorTenant(w, r)
		if !ok {
			return
		}
		p, _ := OperatorPrincipalFromContext(r.Context())
		r.Body = http.MaxBytesReader(w, r.Body, 64*1024)
		var req struct {
			AssetID string `json:"asset_id"`
			ZoneID  string `json:"zone_id"`
			Reason  string `json:"reason"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		if err := db.AssignOTZone(r.Context(), pool, tenantID, p.OperatorID, req.AssetID, req.ZoneID, req.Reason); err != nil {
			handleOTWriteErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "assigned", "asset_id": req.AssetID, "zone_id": req.ZoneID})
	}
}

func HandleListOTAudit(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		tenantID, ok := resolveOperatorTenant(w, r)
		if !ok {
			return
		}
		limit, offset := parsePagination(r)
		items, err := db.ListOTOperatorAudit(r.Context(), pool, tenantID, limit, offset)
		if err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items, "tenant_id": tenantID})
	}
}
