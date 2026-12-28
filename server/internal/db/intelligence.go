package db

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
)

type OTIntelligenceMatch struct {
	MatchID      string    `json:"match_id"`
	TenantID     string    `json:"tenant_id"`
	IndicatorID  string    `json:"indicator_id"`
	EventID      string    `json:"event_id"`
	AssetID      string    `json:"asset_id"`
	MatchedValue string    `json:"matched_value"`
	Explanation  string    `json:"explanation"`
	MatchedAt    time.Time `json:"matched_at"`
}

// EnrichIntelligenceTx matches event attributes against active, non-expired
// tenant-scoped intelligence indicators without mutating raw events.
func EnrichIntelligenceTx(ctx context.Context, tx pgx.Tx, ev *events.CanonicalEvent) error {
	if ev == nil || ev.TenantID == "" || ev.EventID == "" {
		return nil
	}
	candidates := []string{ev.Category}
	var srcIP string
	if ev.Metadata != nil {
		if s, ok := ev.Metadata["src_ip"].(string); ok && s != "" {
			srcIP = s
			candidates = append(candidates, s)
		}
		if d, ok := ev.Metadata["dst_ip"].(string); ok && d != "" {
			candidates = append(candidates, d)
		}
	}

	var assetID string
	if srcIP != "" {
		if err := EnsureOTContextVersionTx(ctx, tx, DefaultOTContextVersion, DefaultOTResolver); err != nil {
			return fmt.Errorf("ensure ot_context_version: %w", err)
		}
		var err error
		assetID, err = ResolveOrCreateOTAssetTx(ctx, tx, ev.TenantID, srcIP, ev.OccurredAt)
		if err != nil {
			return fmt.Errorf("resolve ot_asset: %w", err)
		}
	}

	rows, err := tx.Query(ctx, `
		SELECT indicator_id, indicator_value, explanation
		FROM ot_intelligence_indicators
		WHERE tenant_id = $1
		  AND indicator_value = ANY($2)
		  AND (valid_until IS NULL OR valid_until > NOW())
	`, ev.TenantID, candidates)
	if err != nil {
		return fmt.Errorf("query ot_intelligence_indicators: %w", err)
	}
	defer rows.Close()

	type indRow struct {
		id, val, expl string
	}
	var matched []indRow
	for rows.Next() {
		var r indRow
		if err := rows.Scan(&r.id, &r.val, &r.expl); err != nil {
			return err
		}
		matched = append(matched, r)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, m := range matched {
		matchID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(ev.TenantID+"|intel|"+m.id+"|"+ev.EventID)).String()
		if _, err := tx.Exec(ctx, `
			INSERT INTO ot_intelligence_matches (match_id, tenant_id, indicator_id, event_id, asset_id, matched_value, explanation, matched_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (tenant_id, match_id) DO NOTHING
		`, matchID, ev.TenantID, m.id, ev.EventID, assetID, m.val, m.expl, ev.OccurredAt); err != nil {
			return fmt.Errorf("insert ot_intelligence_match: %w", err)
		}
	}
	return nil
}

func ListOTIntelligenceMatches(ctx context.Context, pool *pgxpool.Pool, tenantID string, limit, offset int) ([]OTIntelligenceMatch, error) {
	rows, err := pool.Query(ctx, `
		SELECT match_id, tenant_id, indicator_id, event_id, asset_id, matched_value, explanation, matched_at
		FROM ot_intelligence_matches
		WHERE tenant_id = $1
		ORDER BY matched_at DESC
		LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OTIntelligenceMatch
	for rows.Next() {
		var r OTIntelligenceMatch
		if err := rows.Scan(&r.MatchID, &r.TenantID, &r.IndicatorID, &r.EventID, &r.AssetID, &r.MatchedValue, &r.Explanation, &r.MatchedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
