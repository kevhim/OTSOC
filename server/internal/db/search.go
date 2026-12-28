package db

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type SearchEventHit struct {
	EventID    string    `json:"event_id"`
	Source     string    `json:"source"`
	Category   string    `json:"category"`
	Severity   string    `json:"severity"`
	Action     string    `json:"action"`
	OccurredAt time.Time `json:"occurred_at"`
}

type SearchResults struct {
	TenantID  string           `json:"tenant_id"`
	Query     string           `json:"query"`
	Events    []SearchEventHit `json:"events"`
	Assets    []OTAsset        `json:"assets"`
	Incidents []OTIncident     `json:"incidents"`
}

// SearchRecords performs a tenant-scoped, parameterized search across events,
// ot_assets, and ot_incidents.
func SearchRecords(ctx context.Context, pool *pgxpool.Pool, tenantID, query string, limit, offset int) (*SearchResults, error) {
	q := strings.TrimSpace(query)
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	pattern := "%" + q + "%"
	res := &SearchResults{
		TenantID:  tenantID,
		Query:     q,
		Events:    []SearchEventHit{},
		Assets:    []OTAsset{},
		Incidents: []OTIncident{},
	}

	evRows, err := pool.Query(ctx, `
		SELECT event_id, source, category, severity, action, occurred_at
		FROM events
		WHERE tenant_id = $1 AND (source ILIKE $2 OR category ILIKE $2 OR action ILIKE $2 OR event_id::text ILIKE $2)
		ORDER BY occurred_at DESC
		LIMIT $3 OFFSET $4
	`, tenantID, pattern, limit, offset)
	if err != nil {
		return nil, err
	}
	defer evRows.Close()
	for evRows.Next() {
		var h SearchEventHit
		if err := evRows.Scan(&h.EventID, &h.Source, &h.Category, &h.Severity, &h.Action, &h.OccurredAt); err != nil {
			return nil, err
		}
		res.Events = append(res.Events, h)
	}
	if err := evRows.Err(); err != nil {
		return nil, err
	}

	assetRows, err := pool.Query(ctx, `
		SELECT asset_id, display_name, asset_type, confidence, lifecycle_status, first_observed_at, last_observed_at
		FROM ot_assets
		WHERE tenant_id = $1 AND (display_name ILIKE $2 OR asset_type ILIKE $2 OR asset_id ILIKE $2)
		ORDER BY last_observed_at DESC
		LIMIT $3 OFFSET $4
	`, tenantID, pattern, limit, offset)
	if err != nil {
		return nil, err
	}
	defer assetRows.Close()
	for assetRows.Next() {
		var a OTAsset
		if err := assetRows.Scan(&a.AssetID, &a.DisplayName, &a.AssetType, &a.Confidence, &a.LifecycleStatus, &a.FirstObservedAt, &a.LastObservedAt); err != nil {
			return nil, err
		}
		res.Assets = append(res.Assets, a)
	}
	if err := assetRows.Err(); err != nil {
		return nil, err
	}

	incRows, err := pool.Query(ctx, `
		SELECT incident_id, tenant_id, asset_id, correlation_rule, severity, status, reason, first_seen_at, last_seen_at
		FROM ot_incidents
		WHERE tenant_id = $1 AND (correlation_rule ILIKE $2 OR reason ILIKE $2 OR incident_id ILIKE $2)
		ORDER BY last_seen_at DESC
		LIMIT $3 OFFSET $4
	`, tenantID, pattern, limit, offset)
	if err != nil {
		return nil, err
	}
	defer incRows.Close()
	for incRows.Next() {
		var i OTIncident
		if err := incRows.Scan(&i.IncidentID, &i.TenantID, &i.AssetID, &i.CorrelationRule, &i.Severity, &i.Status, &i.Reason, &i.FirstSeenAt, &i.LastSeenAt); err != nil {
			return nil, err
		}
		res.Incidents = append(res.Incidents, i)
	}
	return res, incRows.Err()
}
