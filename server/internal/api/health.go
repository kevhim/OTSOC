package api

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// DBPinger checks database connectivity with a bounded context.
type DBPinger interface {
	PingContext(ctx context.Context) error
}

// HandleReadyz returns 200 when the database is reachable, or 503 when degraded/unavailable.
// It never exposes connection strings, credentials, or internal hostnames.
func HandleReadyz(pinger DBPinger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if pinger == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"status": "not_ready",
				"db":     "unconfigured",
			})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pinger.PingContext(ctx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"status": "not_ready",
				"db":     "unavailable",
			})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status": "ready",
			"db":     "ok",
		})
	}
}
