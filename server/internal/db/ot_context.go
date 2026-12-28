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

const (
	DefaultOTContextVersion = "p7.1-v1"
	DefaultOTResolver       = "passive-ip-v1"
)

// EnsureOTContextVersionTx ensures the context version row exists.
func EnsureOTContextVersionTx(ctx context.Context, tx pgx.Tx, version, resolver string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO ot_context_versions (context_version, resolver_version, description)
		VALUES ($1, $2, 'P7.1 passive OT context resolver')
		ON CONFLICT (context_version) DO NOTHING
	`, version, resolver)
	return err
}

// ResolveOrCreateOTAssetTx conservatively resolves an asset by (tenant_id, ip) or creates an UNKNOWN asset.
func ResolveOrCreateOTAssetTx(ctx context.Context, tx pgx.Tx, tenantID, ip string, observedAt time.Time) (string, error) {
	if ip == "" {
		return "", nil
	}
	if err := EnsureOTContextVersionTx(ctx, tx, DefaultOTContextVersion, DefaultOTResolver); err != nil {
		return "", fmt.Errorf("ensure ot_context_version: %w", err)
	}
	var assetID string
	err := tx.QueryRow(ctx, `
		SELECT asset_id FROM ot_assets
		WHERE tenant_id = $1 AND metadata->>'primary_ip' = $2
		LIMIT 1
	`, tenantID, ip).Scan(&assetID)
	if err == nil {
		_, _ = tx.Exec(ctx, `
			UPDATE ot_assets SET last_observed_at = GREATEST(last_observed_at, $3), updated_at = NOW()
			WHERE tenant_id = $1 AND asset_id = $2
		`, tenantID, assetID, observedAt)
		return assetID, nil
	}

	assetID = uuid.NewSHA1(uuid.NameSpaceOID, []byte(tenantID+"|ip|"+ip)).String()
	_, err = tx.Exec(ctx, `
		INSERT INTO ot_assets (
			asset_id, tenant_id, display_name, asset_type, confidence,
			lifecycle_status, first_observed_at, last_observed_at, context_version, metadata
		) VALUES ($1, $2, $3, 'UNKNOWN', 'LOW', 'ACTIVE', $4, $4, $5, jsonb_build_object('primary_ip', $3::text))
		ON CONFLICT (tenant_id, asset_id) DO UPDATE
		SET last_observed_at = GREATEST(ot_assets.last_observed_at, EXCLUDED.last_observed_at),
		    updated_at = NOW()
	`, assetID, tenantID, ip, observedAt, DefaultOTContextVersion)
	if err != nil {
		return "", fmt.Errorf("upsert ot_asset: %w", err)
	}
	return assetID, nil
}

// EnrichCanonicalEventOTContextTx persists immutable passive asset observations for network.flow events.
func EnrichCanonicalEventOTContextTx(ctx context.Context, tx pgx.Tx, ev *events.CanonicalEvent) error {
	if ev == nil || ev.Category != "network.flow" || ev.Metadata == nil {
		return nil
	}
	if err := EnsureOTContextVersionTx(ctx, tx, DefaultOTContextVersion, DefaultOTResolver); err != nil {
		return err
	}

	for _, key := range []string{"src_ip", "dst_ip"} {
		ip, _ := ev.Metadata[key].(string)
		if ip == "" {
			continue
		}
		assetID, err := ResolveOrCreateOTAssetTx(ctx, tx, ev.TenantID, ip, ev.OccurredAt)
		if err != nil {
			return err
		}
		obsID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(ev.TenantID+"|"+ev.EventID+"|"+ip)).String()
		proto, _ := ev.Metadata["proto"].(string)
		_, err = tx.Exec(ctx, `
			INSERT INTO ot_asset_observations (
				observation_id, tenant_id, asset_id, source_event_id,
				source_sensor, source_engine, observation_type, ip_address,
				protocol, observed_at, confidence, resolver_version
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'LOW', $11)
			ON CONFLICT (tenant_id, source_event_id, ip_address) DO NOTHING
		`, obsID, ev.TenantID, assetID, ev.EventID, ev.Source, ev.Source, key, ip, proto, ev.OccurredAt, DefaultOTResolver)
		if err != nil {
			return fmt.Errorf("insert ot_asset_observation: %w", err)
		}
	}
	return nil
}

func modbusOperationClass(fc int) string {
	switch fc {
	case 1, 2, 3, 4:
		return "READ"
	case 5, 6, 15, 16:
		return "WRITE"
	case 7, 8, 11, 12, 17:
		return "DIAGNOSTIC"
	default:
		return "OTHER"
	}
}

func metaInt(m map[string]any, key string) (int, bool) {
	v, ok := m[key]
	if !ok || v == nil {
		return 0, false
	}
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case uint8:
		return int(n), true
	case uint16:
		return int(n), true
	case float64:
		return int(n), true
	default:
		return 0, false
	}
}

// EnrichModbusTransactionTx persists ot_modbus_transactions from ot.modbus events and correlates request/response pairs.
func EnrichModbusTransactionTx(ctx context.Context, tx pgx.Tx, ev *events.CanonicalEvent) error {
	if ev == nil || ev.Category != "ot.modbus" || ev.Metadata == nil {
		return nil
	}
	txID, ok1 := metaInt(ev.Metadata, "tx_id")
	unitID, ok2 := metaInt(ev.Metadata, "unit_id")
	fc, ok3 := metaInt(ev.Metadata, "function_code")
	if !ok1 || !ok2 || !ok3 {
		return nil
	}

	srcIP, _ := ev.Metadata["src_ip"].(string)
	dstIP, _ := ev.Metadata["dst_ip"].(string)
	connUID, _ := ev.Metadata["uid"].(string)
	srcAssetID, _ := ResolveOrCreateOTAssetTx(ctx, tx, ev.TenantID, srcIP, ev.OccurredAt)
	dstAssetID, _ := ResolveOrCreateOTAssetTx(ctx, tx, ev.TenantID, dstIP, ev.OccurredAt)

	dir, _ := ev.Metadata["direction"].(string)
	status := "REQUEST_ONLY"
	if fc >= 0x80 {
		status = "EXCEPTION"
	} else if dir == "response" {
		tag, err := tx.Exec(ctx, `
			UPDATE ot_modbus_transactions
			SET match_status = 'MATCHED'
			WHERE tenant_id = $1 AND tx_id = $2 AND unit_id = $3 AND match_status = 'REQUEST_ONLY'
			  AND COALESCE(src_asset_id, '') = $4 AND COALESCE(dst_asset_id, '') = $5
			  AND connection_uid = $6
		`, ev.TenantID, txID, unitID, srcAssetID, dstAssetID, connUID)
		if err != nil {
			return fmt.Errorf("correlate modbus response: %w", err)
		}
		if tag.RowsAffected() > 0 {
			status = "MATCHED"
		} else {
			status = "RESPONSE_ONLY"
		}
	}

	recID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(ev.TenantID+"|modbus|"+ev.EventID)).String()
	_, err := tx.Exec(ctx, `
		INSERT INTO ot_modbus_transactions (
			tx_record_id, tenant_id, source_event_id, src_asset_id, dst_asset_id,
			tx_id, unit_id, function_code, operation_class, match_status, observed_at, connection_uid
		) VALUES ($1, $2, $3, NULLIF($4, ''), NULLIF($5, ''), $6, $7, $8, $9, $10, $11, $12)
		ON CONFLICT (tenant_id, tx_record_id) DO NOTHING
	`, recID, ev.TenantID, ev.EventID, srcAssetID, dstAssetID, txID, unitID, fc, modbusOperationClass(fc), status, ev.OccurredAt, connUID)
	if err != nil {
		return fmt.Errorf("insert ot_modbus_transaction: %w", err)
	}
	return nil
}

type OTAsset struct {
	AssetID         string    `json:"asset_id"`
	DisplayName     string    `json:"display_name"`
	AssetType       string    `json:"asset_type"`
	Confidence      string    `json:"confidence"`
	LifecycleStatus string    `json:"lifecycle_status"`
	FirstObservedAt time.Time `json:"first_observed_at"`
	LastObservedAt  time.Time `json:"last_observed_at"`
	ContextVersion  string    `json:"context_version"`
}

type OTZone struct {
	ZoneID        string `json:"zone_id"`
	Name          string `json:"name"`
	Purpose       string `json:"purpose"`
	SecurityLevel string `json:"security_level"`
	ConfigSource  string `json:"config_source"`
	Version       int    `json:"version"`
}

type OTConduit struct {
	ConduitID           string `json:"conduit_id"`
	SrcZoneID           string `json:"src_zone_id"`
	DstZoneID           string `json:"dst_zone_id"`
	Directionality      string `json:"directionality"`
	Protocol            string `json:"protocol"`
	DstPort             *int   `json:"dst_port,omitempty"`
	AuthorizationStatus string `json:"authorization_status"`
	ConfigSource        string `json:"config_source"`
}

type OTModbusTransaction struct {
	TxRecordID     string    `json:"tx_record_id"`
	SourceEventID  string    `json:"source_event_id"`
	SrcAssetID     *string   `json:"src_asset_id,omitempty"`
	DstAssetID     *string   `json:"dst_asset_id,omitempty"`
	TxID           int       `json:"tx_id"`
	UnitID         int       `json:"unit_id"`
	FunctionCode   int       `json:"function_code"`
	OperationClass string    `json:"operation_class"`
	MatchStatus    string    `json:"match_status"`
	ObservedAt     time.Time `json:"observed_at"`
}

func ListOTAssets(ctx context.Context, pool *pgxpool.Pool, tenantID string, limit, offset int) ([]OTAsset, error) {
	rows, err := pool.Query(ctx, `
		SELECT asset_id, display_name, asset_type, confidence, lifecycle_status, first_observed_at, last_observed_at, context_version
		FROM ot_assets WHERE tenant_id = $1 ORDER BY last_observed_at DESC LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []OTAsset{}
	for rows.Next() {
		var a OTAsset
		if err := rows.Scan(&a.AssetID, &a.DisplayName, &a.AssetType, &a.Confidence, &a.LifecycleStatus, &a.FirstObservedAt, &a.LastObservedAt, &a.ContextVersion); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func ListOTZones(ctx context.Context, pool *pgxpool.Pool, tenantID string, limit, offset int) ([]OTZone, error) {
	rows, err := pool.Query(ctx, `
		SELECT zone_id, name, purpose, security_level, config_source, version
		FROM ot_zones WHERE tenant_id = $1 ORDER BY zone_id ASC LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []OTZone{}
	for rows.Next() {
		var z OTZone
		if err := rows.Scan(&z.ZoneID, &z.Name, &z.Purpose, &z.SecurityLevel, &z.ConfigSource, &z.Version); err != nil {
			return nil, err
		}
		out = append(out, z)
	}
	return out, rows.Err()
}

func ListOTConduits(ctx context.Context, pool *pgxpool.Pool, tenantID string, limit, offset int) ([]OTConduit, error) {
	rows, err := pool.Query(ctx, `
		SELECT conduit_id, src_zone_id, dst_zone_id, directionality, protocol, dst_port, authorization_status, config_source
		FROM ot_conduits WHERE tenant_id = $1 ORDER BY conduit_id ASC LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []OTConduit{}
	for rows.Next() {
		var c OTConduit
		if err := rows.Scan(&c.ConduitID, &c.SrcZoneID, &c.DstZoneID, &c.Directionality, &c.Protocol, &c.DstPort, &c.AuthorizationStatus, &c.ConfigSource); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func ListOTModbusTransactions(ctx context.Context, pool *pgxpool.Pool, tenantID string, limit, offset int) ([]OTModbusTransaction, error) {
	rows, err := pool.Query(ctx, `
		SELECT tx_record_id, source_event_id::text, src_asset_id, dst_asset_id, tx_id, unit_id, function_code, operation_class, match_status, observed_at
		FROM ot_modbus_transactions WHERE tenant_id = $1 ORDER BY observed_at DESC LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []OTModbusTransaction{}
	for rows.Next() {
		var m OTModbusTransaction
		if err := rows.Scan(&m.TxRecordID, &m.SourceEventID, &m.SrcAssetID, &m.DstAssetID, &m.TxID, &m.UnitID, &m.FunctionCode, &m.OperationClass, &m.MatchStatus, &m.ObservedAt); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
