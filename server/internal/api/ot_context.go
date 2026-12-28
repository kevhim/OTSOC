package api

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/server/internal/db"
)

func parsePagination(r *http.Request) (int, int) {
	limit := 50
	offset := 0
	if l, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && l > 0 && l <= 100 {
		limit = l
	}
	if o, err := strconv.Atoi(r.URL.Query().Get("offset")); err == nil && o >= 0 {
		offset = o
	}
	return limit, offset
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func HandleListOTAssets(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenantID, ok := resolveOperatorTenant(w, r)
		if !ok {
			return
		}
		limit, offset := parsePagination(r)
		items, err := db.ListOTAssets(r.Context(), pool, tenantID, limit, offset)
		if err != nil {
			http.Error(w, "failed to list ot assets", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, items)
	}
}

func HandleListOTZones(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenantID, ok := resolveOperatorTenant(w, r)
		if !ok {
			return
		}
		limit, offset := parsePagination(r)
		items, err := db.ListOTZones(r.Context(), pool, tenantID, limit, offset)
		if err != nil {
			http.Error(w, "failed to list ot zones", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, items)
	}
}

func HandleListOTConduits(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenantID, ok := resolveOperatorTenant(w, r)
		if !ok {
			return
		}
		limit, offset := parsePagination(r)
		items, err := db.ListOTConduits(r.Context(), pool, tenantID, limit, offset)
		if err != nil {
			http.Error(w, "failed to list ot conduits", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, items)
	}
}

func HandleListOTModbusTransactions(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenantID, ok := resolveOperatorTenant(w, r)
		if !ok {
			return
		}
		limit, offset := parsePagination(r)
		items, err := db.ListOTModbusTransactions(r.Context(), pool, tenantID, limit, offset)
		if err != nil {
			http.Error(w, "failed to list ot modbus transactions", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, items)
	}
}

func resolveOperatorTenant(w http.ResponseWriter, r *http.Request) (string, bool) {
	p, ok := OperatorPrincipalFromContext(r.Context())
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return "", false
	}
	reqTenant := r.URL.Query().Get("tenant_id")
	if reqTenant == "" {
		http.Error(w, "tenant_id is required", http.StatusBadRequest)
		return "", false
	}
	if !p.IsGlobalAdmin && !p.AllowedTenants[reqTenant] {
		http.Error(w, "forbidden", http.StatusForbidden)
		return "", false
	}
	return reqTenant, true
}
