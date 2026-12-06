package db

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// CentralRetentionPolicyConfig captures optional candidate retention/archival bounds
// evaluated strictly in dry-run preview mode. Zero values keep live policies disabled.
type CentralRetentionPolicyConfig struct {
	ScanStatusMaxAgeDays          int  `json:"scan_status_max_age_days"`
	ScanStatusConflictMaxAgeDays  int  `json:"scan_status_conflict_max_age_days"`
	StreamConflictMaxAgeDays      int  `json:"stream_conflict_max_age_days"`
	QuarantinedConflictMaxAgeDays int  `json:"quarantined_conflict_max_age_days"`
	ArchiveEnabled                bool `json:"archive_enabled"`
}

// Validate verifies candidate central retention configuration values without activating mutations.
func (c CentralRetentionPolicyConfig) Validate() error {
	if c.ScanStatusMaxAgeDays < 0 ||
		c.ScanStatusConflictMaxAgeDays < 0 ||
		c.StreamConflictMaxAgeDays < 0 ||
		c.QuarantinedConflictMaxAgeDays < 0 {
		return fmt.Errorf("%w: central retention age bounds must not be negative", ErrInvalidScanStatus)
	}
	return nil
}

// IsEnabled reports whether any candidate central retention/archival threshold is active.
func (c CentralRetentionPolicyConfig) IsEnabled() bool {
	return c.Validate() == nil && (c.ArchiveEnabled ||
		c.ScanStatusMaxAgeDays > 0 ||
		c.ScanStatusConflictMaxAgeDays > 0 ||
		c.StreamConflictMaxAgeDays > 0 ||
		c.QuarantinedConflictMaxAgeDays > 0)
}

// CentralTableMetadata describes PostgreSQL storage, partitioning, and archival metadata availability.
type CentralTableMetadata struct {
	TableName              string   `json:"table_name"`
	Exists                 bool     `json:"exists"`
	Partitioned            bool     `json:"partitioned"`
	TotalRelationBytes     int64    `json:"total_relation_bytes,omitempty"`
	AvailableColumns       []string `json:"available_timestamp_or_lifecycle_columns"`
	MissingArchivalColumns []string `json:"missing_archival_columns"`
}

// CentralScanStatusStats captures read-only counts and timestamps from detection_scan_statuses.
type CentralScanStatusStats struct {
	TotalRows                int64                `json:"total_rows"`
	EstimatedPayloadBytes    int64                `json:"estimated_payload_bytes"`
	CompleteNoFindingsRows   int64                `json:"complete_no_findings_rows"`
	CompleteWithFindingsRows int64                `json:"complete_with_findings_rows"`
	PartialRows              int64                `json:"partial_rows"`
	FailedRows               int64                `json:"failed_rows"`
	DistinctTenants          int64                `json:"distinct_tenants"`
	DistinctDevices          int64                `json:"distinct_devices"`
	DistinctStreams          int64                `json:"distinct_streams"`
	OldestCommittedAt        *time.Time           `json:"oldest_committed_at,omitempty"`
	NewestCommittedAt        *time.Time           `json:"newest_committed_at,omitempty"`
	Metadata                 CentralTableMetadata `json:"metadata"`
}

// CentralConflictTableStats captures read-only counts and timestamps from a conflict audit table.
type CentralConflictTableStats struct {
	TotalRows        int64                `json:"total_rows"`
	ByReason         map[string]int64     `json:"by_reason"`
	OldestDetectedAt *time.Time           `json:"oldest_detected_at,omitempty"`
	NewestDetectedAt *time.Time           `json:"newest_detected_at,omitempty"`
	Metadata         CentralTableMetadata `json:"metadata"`
}

// CentralQuarantineTableStats captures read-only counts and protection metadata from quarantined_conflict_events.
type CentralQuarantineTableStats struct {
	TotalRows             int64                `json:"total_rows"`
	ProtectedPayloadBytes int64                `json:"protected_payload_bytes"`
	AES256GCMRows         int64                `json:"aes_256_gcm_rows"`
	RestrictedGzipRows    int64                `json:"restricted_gzip_rows"`
	ByState               map[string]int64     `json:"by_state"`
	OldestQuarantinedAt   *time.Time           `json:"oldest_quarantined_at,omitempty"`
	NewestQuarantinedAt   *time.Time           `json:"newest_quarantined_at,omitempty"`
	Metadata              CentralTableMetadata `json:"metadata"`
}

// CentralRetentionReadinessReport reports non-destructive PostgreSQL scan-status and conflict readiness.
type CentralRetentionReadinessReport struct {
	TenantScope               string                      `json:"tenant_scope,omitempty"`
	RetentionPolicyConfigured bool                        `json:"retention_policy_configured"`
	ArchivalActive            bool                        `json:"archival_active"`
	ConflictTTLActive         bool                        `json:"conflict_ttl_active"`
	DryRunOnly                bool                        `json:"dry_run_only"`
	LiveMutationsActive       bool                        `json:"live_mutations_active"`
	PendingGatedDecisions     []string                    `json:"pending_gated_decisions"`
	ScanStatuses              CentralScanStatusStats      `json:"scan_statuses"`
	ScanStatusConflicts       CentralConflictTableStats   `json:"scan_status_conflicts"`
	StreamGenerationConflicts CentralConflictTableStats   `json:"stream_generation_conflicts"`
	QuarantinedConflictEvents CentralQuarantineTableStats `json:"quarantined_conflict_events"`
}

// CentralRetentionDryRunPreview reports strictly read-only projections for candidate central retention rules.
type CentralRetentionDryRunPreview struct {
	TenantScope                     string                           `json:"tenant_scope,omitempty"`
	DryRunOnly                      bool                             `json:"dry_run_only"`
	DatabaseMutated                 bool                             `json:"database_mutated"`
	PolicyConfigured                bool                             `json:"policy_configured"`
	Policy                          CentralRetentionPolicyConfig     `json:"policy"`
	DisabledReason                  string                           `json:"disabled_reason,omitempty"`
	AsOfUTC                         time.Time                        `json:"as_of_utc"`
	EligibleScanStatusArchivalRows  int64                            `json:"eligible_scan_status_archival_rows"`
	EligibleScanStatusConflictRows  int64                            `json:"eligible_scan_status_conflict_rows"`
	EligibleStreamConflictRows      int64                            `json:"eligible_stream_conflict_rows"`
	EligibleQuarantinedConflictRows int64                            `json:"eligible_quarantined_conflict_rows"`
	RetainedScanStatusRows          int64                            `json:"retained_scan_status_rows"`
	RetainedScanStatusConflictRows  int64                            `json:"retained_scan_status_conflict_rows"`
	RetainedStreamConflictRows      int64                            `json:"retained_stream_conflict_rows"`
	RetainedQuarantinedConflictRows int64                            `json:"retained_quarantined_conflict_rows"`
	Baseline                        *CentralRetentionReadinessReport `json:"baseline"`
}

func pendingCentralGatedDecisions() []string {
	return []string{
		"central_postgresql_evidence_archival",
		"scan_status_conflicts_ttl",
		"stream_generation_conflicts_and_quarantine_ttl",
		"postgresql_declarative_partitioning",
	}
}

func (r *Repository) inspectCentralTableMetadata(
	ctx context.Context,
	tableName string,
	includeRelationBytes bool,
	expectedCols []string,
) (CentralTableMetadata, error) {
	meta := CentralTableMetadata{
		TableName: tableName,
	}

	var exists, partitioned bool
	var relBytes int64
	if err := r.pool.QueryRow(ctx, `
		SELECT c.oid IS NOT NULL,
		       COALESCE(c.relkind::text, '') = 'p',
		       COALESCE(pg_total_relation_size(c.oid), 0)::bigint
		FROM (SELECT to_regclass($1) AS oid) reg
		LEFT JOIN pg_class c ON c.oid = reg.oid
	`, tableName).Scan(&exists, &partitioned, &relBytes); err != nil {
		return meta, fmt.Errorf("inspect relation metadata for %s: %w", tableName, err)
	}
	meta.Exists = exists
	meta.Partitioned = partitioned
	if includeRelationBytes {
		meta.TotalRelationBytes = relBytes
	}
	if !exists {
		meta.MissingArchivalColumns = append([]string(nil), expectedCols...)
		return meta, nil
	}

	rows, err := r.pool.Query(ctx, `
		SELECT column_name
		FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = $1
	`, tableName)
	if err != nil {
		return meta, fmt.Errorf("inspect columns for %s: %w", tableName, err)
	}
	defer rows.Close()

	present := make(map[string]bool)
	for rows.Next() {
		var col string
		if scanErr := rows.Scan(&col); scanErr != nil {
			return meta, scanErr
		}
		present[col] = true
	}
	if err := rows.Err(); err != nil {
		return meta, err
	}

	for _, col := range expectedCols {
		if present[col] {
			meta.AvailableColumns = append(meta.AvailableColumns, col)
		} else {
			meta.MissingArchivalColumns = append(meta.MissingArchivalColumns, col)
		}
	}
	return meta, nil
}

// InspectRetentionReadiness inspects existing PostgreSQL scan-status and conflict tables without deleting,
// archiving, expiring, or partitioning any records. Optional tenantID isolates metrics strictly by tenant.
func (r *Repository) InspectRetentionReadiness(ctx context.Context, tenantID string) (*CentralRetentionReadinessReport, error) {
	if r == nil || r.pool == nil {
		return nil, fmt.Errorf("repository database pool unavailable")
	}
	tenantScope := strings.TrimSpace(tenantID)
	includeRelBytes := (tenantScope == "")

	report := &CentralRetentionReadinessReport{
		TenantScope:               tenantScope,
		RetentionPolicyConfigured: false,
		ArchivalActive:            false,
		ConflictTTLActive:         false,
		DryRunOnly:                true,
		LiveMutationsActive:       false,
		PendingGatedDecisions:     pendingCentralGatedDecisions(),
		ScanStatusConflicts: CentralConflictTableStats{
			ByReason: make(map[string]int64),
		},
		StreamGenerationConflicts: CentralConflictTableStats{
			ByReason: make(map[string]int64),
		},
		QuarantinedConflictEvents: CentralQuarantineTableStats{
			ByState: make(map[string]int64),
		},
	}

	var err error
	report.ScanStatuses.Metadata, err = r.inspectCentralTableMetadata(
		ctx, "detection_scan_statuses", includeRelBytes,
		[]string{"committed_at", "archived_at", "retention_expires_at"},
	)
	if err != nil {
		return nil, err
	}
	report.ScanStatusConflicts.Metadata, err = r.inspectCentralTableMetadata(
		ctx, "scan_status_conflicts", includeRelBytes,
		[]string{"detected_at", "archived_at", "retention_expires_at"},
	)
	if err != nil {
		return nil, err
	}
	report.StreamGenerationConflicts.Metadata, err = r.inspectCentralTableMetadata(
		ctx, "stream_generation_conflicts", includeRelBytes,
		[]string{"detected_at", "archived_at", "retention_expires_at"},
	)
	if err != nil {
		return nil, err
	}
	report.QuarantinedConflictEvents.Metadata, err = r.inspectCentralTableMetadata(
		ctx, "quarantined_conflict_events", includeRelBytes,
		[]string{"quarantine_state", "quarantined_at", "archived_at", "retention_expires_at"},
	)
	if err != nil {
		return nil, err
	}

	if report.ScanStatuses.Metadata.Exists {
		if err := r.populateCentralScanStatusStats(ctx, tenantScope, &report.ScanStatuses); err != nil {
			return nil, err
		}
	}
	if report.ScanStatusConflicts.Metadata.Exists {
		if err := r.populateCentralConflictStats(ctx, "scan_status_conflicts", tenantScope, &report.ScanStatusConflicts); err != nil {
			return nil, err
		}
	}
	if report.StreamGenerationConflicts.Metadata.Exists {
		if err := r.populateCentralConflictStats(ctx, "stream_generation_conflicts", tenantScope, &report.StreamGenerationConflicts); err != nil {
			return nil, err
		}
	}
	if report.QuarantinedConflictEvents.Metadata.Exists {
		if err := r.populateCentralQuarantineStats(ctx, tenantScope, &report.QuarantinedConflictEvents); err != nil {
			return nil, err
		}
	}

	return report, nil
}

func (r *Repository) populateCentralScanStatusStats(ctx context.Context, tenantScope string, dst *CentralScanStatusStats) error {
	whereClause := ""
	var args []interface{}
	if tenantScope != "" {
		whereClause = " WHERE tenant_id = $1"
		args = append(args, tenantScope)
	}

	query := fmt.Sprintf(`
		SELECT
			COUNT(*)::bigint,
			COALESCE(SUM(
				octet_length(status_id::text) +
				octet_length(tenant_id) +
				octet_length(device_id) +
				octet_length(stream_generation_id::text) +
				octet_length(source_event_id::text) +
				octet_length(scan_status) +
				octet_length(partial_reasons::text) +
				octet_length(errors::text) +
				octet_length(payload_sha256)
			), 0)::bigint,
			COUNT(*) FILTER (WHERE scan_status = 'COMPLETE_NO_FINDINGS')::bigint,
			COUNT(*) FILTER (WHERE scan_status = 'COMPLETE_WITH_FINDINGS')::bigint,
			COUNT(*) FILTER (WHERE scan_status IN ('PARTIAL_SCAN_BUDGET_EXCEEDED', 'PARTIAL_SCAN_RULE_TIMEOUT'))::bigint,
			COUNT(*) FILTER (WHERE scan_status = 'FAILED')::bigint,
			COUNT(DISTINCT tenant_id)::bigint,
			COUNT(DISTINCT device_id)::bigint,
			COUNT(DISTINCT (device_id || '|' || stream_generation_id::text))::bigint,
			MIN(committed_at),
			MAX(committed_at)
		FROM detection_scan_statuses%s
	`, whereClause)

	return r.pool.QueryRow(ctx, query, args...).Scan(
		&dst.TotalRows,
		&dst.EstimatedPayloadBytes,
		&dst.CompleteNoFindingsRows,
		&dst.CompleteWithFindingsRows,
		&dst.PartialRows,
		&dst.FailedRows,
		&dst.DistinctTenants,
		&dst.DistinctDevices,
		&dst.DistinctStreams,
		&dst.OldestCommittedAt,
		&dst.NewestCommittedAt,
	)
}

func (r *Repository) populateCentralConflictStats(ctx context.Context, tableName, tenantScope string, dst *CentralConflictTableStats) error {
	if tableName != "scan_status_conflicts" && tableName != "stream_generation_conflicts" {
		return fmt.Errorf("unsupported conflict inspection table %q", tableName)
	}
	whereClause := ""
	var args []interface{}
	if tenantScope != "" {
		whereClause = " WHERE tenant_id = $1"
		args = append(args, tenantScope)
	}

	aggQuery := fmt.Sprintf(`
		SELECT COUNT(*)::bigint, MIN(detected_at), MAX(detected_at)
		FROM %s%s
	`, tableName, whereClause)
	if err := r.pool.QueryRow(ctx, aggQuery, args...).Scan(&dst.TotalRows, &dst.OldestDetectedAt, &dst.NewestDetectedAt); err != nil {
		return fmt.Errorf("query %s summary: %w", tableName, err)
	}

	reasonQuery := fmt.Sprintf(`
		SELECT conflict_reason, COUNT(*)::bigint
		FROM %s%s
		GROUP BY conflict_reason
		ORDER BY conflict_reason ASC
	`, tableName, whereClause)
	rows, err := r.pool.Query(ctx, reasonQuery, args...)
	if err != nil {
		return fmt.Errorf("query %s reasons: %w", tableName, err)
	}
	defer rows.Close()
	for rows.Next() {
		var reason string
		var cnt int64
		if scanErr := rows.Scan(&reason, &cnt); scanErr != nil {
			return scanErr
		}
		dst.ByReason[reason] = cnt
	}
	return rows.Err()
}

func (r *Repository) populateCentralQuarantineStats(ctx context.Context, tenantScope string, dst *CentralQuarantineTableStats) error {
	whereClause := ""
	var args []interface{}
	if tenantScope != "" {
		whereClause = " WHERE tenant_id = $1"
		args = append(args, tenantScope)
	}

	aggQuery := fmt.Sprintf(`
		SELECT
			COUNT(*)::bigint,
			COALESCE(SUM(octet_length(protected_payload)), 0)::bigint,
			COUNT(*) FILTER (WHERE protection_mode = 'AES_256_GCM')::bigint,
			COUNT(*) FILTER (WHERE protection_mode = 'RESTRICTED_GZIP')::bigint,
			MIN(quarantined_at),
			MAX(quarantined_at)
		FROM quarantined_conflict_events%s
	`, whereClause)
	if err := r.pool.QueryRow(ctx, aggQuery, args...).Scan(
		&dst.TotalRows,
		&dst.ProtectedPayloadBytes,
		&dst.AES256GCMRows,
		&dst.RestrictedGzipRows,
		&dst.OldestQuarantinedAt,
		&dst.NewestQuarantinedAt,
	); err != nil {
		return fmt.Errorf("query quarantined_conflict_events summary: %w", err)
	}

	stateQuery := fmt.Sprintf(`
		SELECT quarantine_state, COUNT(*)::bigint
		FROM quarantined_conflict_events%s
		GROUP BY quarantine_state
		ORDER BY quarantine_state ASC
	`, whereClause)
	rows, err := r.pool.Query(ctx, stateQuery, args...)
	if err != nil {
		return fmt.Errorf("query quarantined_conflict_events states: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var cnt int64
		if scanErr := rows.Scan(&state, &cnt); scanErr != nil {
			return scanErr
		}
		dst.ByState[state] = cnt
	}
	return rows.Err()
}

// PreviewCentralRetention computes non-destructive dry-run projections for candidate central retention
// rules relative to asOfUTC without deleting, archiving, expiring, or partitioning any PostgreSQL records.
func (r *Repository) PreviewCentralRetention(
	ctx context.Context,
	tenantID string,
	asOfUTC time.Time,
	candidate CentralRetentionPolicyConfig,
) (*CentralRetentionDryRunPreview, error) {
	if err := candidate.Validate(); err != nil {
		return nil, err
	}
	if asOfUTC.IsZero() {
		asOfUTC = time.Now().UTC()
	} else {
		asOfUTC = asOfUTC.UTC()
	}

	baseline, err := r.InspectRetentionReadiness(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	preview := &CentralRetentionDryRunPreview{
		TenantScope:                     baseline.TenantScope,
		DryRunOnly:                      true,
		DatabaseMutated:                 false,
		PolicyConfigured:                candidate.IsEnabled(),
		Policy:                          candidate,
		AsOfUTC:                         asOfUTC,
		RetainedScanStatusRows:          baseline.ScanStatuses.TotalRows,
		RetainedScanStatusConflictRows:  baseline.ScanStatusConflicts.TotalRows,
		RetainedStreamConflictRows:      baseline.StreamGenerationConflicts.TotalRows,
		RetainedQuarantinedConflictRows: baseline.QuarantinedConflictEvents.TotalRows,
		Baseline:                        baseline,
	}

	if !candidate.IsEnabled() {
		preview.DisabledReason = "zero-valued central retention/archival configuration keeps live archival and conflict TTL disabled"
		return preview, nil
	}

	countOlder := func(tableName, tsCol string, ageDays int) (int64, error) {
		if ageDays <= 0 {
			return 0, nil
		}
		cutoff := asOfUTC.Add(-time.Duration(ageDays) * 24 * time.Hour)
		var cnt int64
		if baseline.TenantScope != "" {
			q := fmt.Sprintf("SELECT COUNT(*)::bigint FROM %s WHERE tenant_id = $1 AND %s < $2", tableName, tsCol)
			if qErr := r.pool.QueryRow(ctx, q, baseline.TenantScope, cutoff).Scan(&cnt); qErr != nil {
				return 0, qErr
			}
			return cnt, nil
		}
		q := fmt.Sprintf("SELECT COUNT(*)::bigint FROM %s WHERE %s < $1", tableName, tsCol)
		if qErr := r.pool.QueryRow(ctx, q, cutoff).Scan(&cnt); qErr != nil {
			return 0, qErr
		}
		return cnt, nil
	}

	if baseline.ScanStatuses.Metadata.Exists && candidate.ScanStatusMaxAgeDays > 0 {
		el, qErr := countOlder("detection_scan_statuses", "committed_at", candidate.ScanStatusMaxAgeDays)
		if qErr != nil {
			return nil, fmt.Errorf("preview detection_scan_statuses archival eligibility: %w", qErr)
		}
		preview.EligibleScanStatusArchivalRows = el
		preview.RetainedScanStatusRows = baseline.ScanStatuses.TotalRows - el
	}
	if baseline.ScanStatusConflicts.Metadata.Exists && candidate.ScanStatusConflictMaxAgeDays > 0 {
		el, qErr := countOlder("scan_status_conflicts", "detected_at", candidate.ScanStatusConflictMaxAgeDays)
		if qErr != nil {
			return nil, fmt.Errorf("preview scan_status_conflicts expiration eligibility: %w", qErr)
		}
		preview.EligibleScanStatusConflictRows = el
		preview.RetainedScanStatusConflictRows = baseline.ScanStatusConflicts.TotalRows - el
	}
	if baseline.StreamGenerationConflicts.Metadata.Exists && candidate.StreamConflictMaxAgeDays > 0 {
		el, qErr := countOlder("stream_generation_conflicts", "detected_at", candidate.StreamConflictMaxAgeDays)
		if qErr != nil {
			return nil, fmt.Errorf("preview stream_generation_conflicts expiration eligibility: %w", qErr)
		}
		preview.EligibleStreamConflictRows = el
		preview.RetainedStreamConflictRows = baseline.StreamGenerationConflicts.TotalRows - el
	}
	if baseline.QuarantinedConflictEvents.Metadata.Exists && candidate.QuarantinedConflictMaxAgeDays > 0 {
		el, qErr := countOlder("quarantined_conflict_events", "quarantined_at", candidate.QuarantinedConflictMaxAgeDays)
		if qErr != nil {
			return nil, fmt.Errorf("preview quarantined_conflict_events expiration eligibility: %w", qErr)
		}
		preview.EligibleQuarantinedConflictRows = el
		preview.RetainedQuarantinedConflictRows = baseline.QuarantinedConflictEvents.TotalRows - el
	}

	return preview, nil
}
