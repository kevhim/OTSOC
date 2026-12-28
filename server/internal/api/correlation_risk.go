package api

import (
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/server/internal/db"
)

func HandleListOTIncidents(pool *pgxpool.Pool) http.HandlerFunc {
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
		items, err := db.ListOTIncidents(r.Context(), pool, tenantID, limit, offset)
		if err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items, "tenant_id": tenantID})
	}
}

func HandleListOTRiskAssessments(pool *pgxpool.Pool) http.HandlerFunc {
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
		items, err := db.ListOTRiskAssessments(r.Context(), pool, tenantID, limit, offset)
		if err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items, "tenant_id": tenantID})
	}
}

func HandleTransitionOTIncident(pool *pgxpool.Pool) http.HandlerFunc {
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
			IncidentID string `json:"incident_id"`
			Status     string `json:"status"`
			Reason     string `json:"reason"`
		}
		if !decodeBoundedJSON(w, r, &req) {
			return
		}
		if err := db.TransitionOTIncidentStatus(r.Context(), pool, tenantID, p.OperatorID, req.IncidentID, req.Status, req.Reason); err != nil {
			handleOTWriteErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": req.Status, "incident_id": req.IncidentID})
	}
}
