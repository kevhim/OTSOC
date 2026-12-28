package api

import (
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/server/internal/db"
)

func HandleListOTIntelligence(pool *pgxpool.Pool) http.HandlerFunc {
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
		items, err := db.ListOTIntelligenceMatches(r.Context(), pool, tenantID, limit, offset)
		if err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items, "tenant_id": tenantID})
	}
}
