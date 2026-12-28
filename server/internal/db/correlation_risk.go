package db

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"redcyberfox/pkg/events"
)

const RiskRuleVersion = "p8-v1"

type OTIncident struct {
	IncidentID       string    `json:"incident_id"`
	TenantID         string    `json:"tenant_id"`
	AssetID          string    `json:"asset_id"`
	CorrelationRule  string    `json:"correlation_rule"`
	Severity         string    `json:"severity"`
	Status           string    `json:"status"`
	EvidenceEventIDs []string  `json:"evidence_event_ids"`
	Reason           string    `json:"reason"`
	FirstSeenAt      time.Time `json:"first_seen_at"`
	LastSeenAt       time.Time `json:"last_seen_at"`
}

type OTRiskAssessment struct {
	AssessmentID         string         `json:"assessment_id"`
	TenantID             string         `json:"tenant_id"`
	AssetID              string         `json:"asset_id"`
	RiskScore            int            `json:"risk_score"`
	RiskLevel            string         `json:"risk_level"`
	RuleVersion          string         `json:"rule_version"`
	Factors              map[string]int `json:"factors"`
	ContributingEventIDs []string       `json:"contributing_event_ids"`
	Reason               string         `json:"reason"`
	AssessedAt           time.Time      `json:"assessed_at"`
}

// CorrelateAndAssessRiskTx deterministically correlates high-signal events into
// ot_incidents and computes explainable, evidence-backed ot_risk_assessments.
func CorrelateAndAssessRiskTx(ctx context.Context, tx pgx.Tx, ev *events.CanonicalEvent) error {
	if ev == nil || ev.TenantID == "" || ev.EventID == "" {
		return nil
	}

	var srcIP string
	if ev.Metadata != nil {
		srcIP, _ = ev.Metadata["src_ip"].(string)
	}
	assetID, err := ResolveOrCreateOTAssetTx(ctx, tx, ev.TenantID, srcIP, ev.OccurredAt)
	if err != nil {
		return err
	}

	factors := map[string]int{}
	score := 0
	rule := ""
	reasonParts := []string{}

	sev := strings.ToUpper(strings.TrimSpace(ev.Severity))
	switch sev {
	case "CRITICAL", "FATAL":
		factors["severity_critical"] = 50
		score += 50
		rule = "HIGH_SEVERITY_EVENT"
		reasonParts = append(reasonParts, "severity="+sev)
	case "HIGH":
		factors["severity_high"] = 35
		score += 35
		rule = "HIGH_SEVERITY_EVENT"
		reasonParts = append(reasonParts, "severity=HIGH")
	}

	if ev.Category == "ids.alert" {
		factors["ids_alert"] = 30
		score += 30
		if rule == "" {
			rule = "IDS_ALERT_CORRELATION"
		}
		reasonParts = append(reasonParts, "category=ids.alert")
	}

	if ev.Category == "ot.modbus" && ev.Metadata != nil {
		if fc, ok := metaInt(ev.Metadata, "function_code"); ok {
			if fc >= 0x80 {
				factors["modbus_exception"] = 25
				score += 25
				if rule == "" {
					rule = "MODBUS_EXCEPTION"
				}
				reasonParts = append(reasonParts, fmt.Sprintf("modbus_exception_fc=%d", fc))
			} else if modbusOperationClass(fc) == "WRITE" {
				factors["modbus_write"] = 15
				score += 15
				reasonParts = append(reasonParts, fmt.Sprintf("modbus_write_fc=%d", fc))
			}
		}
	}

	if score == 0 {
		return nil
	}
	if score > 100 {
		score = 100
	}

	level := "LOW"
	switch {
	case score >= 75:
		level = "CRITICAL"
	case score >= 50:
		level = "HIGH"
	case score >= 25:
		level = "MEDIUM"
	}

	reason := strings.Join(reasonParts, "; ")
	evIDsJSON, _ := json.Marshal([]string{ev.EventID})
	factorsJSON, _ := json.Marshal(factors)

	if rule != "" {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, ev.TenantID+"|"+rule+"|"+assetID); err != nil {
			return fmt.Errorf("advisory lock ot_incident: %w", err)
		}
		var existingID string
		var existingEvJSON []byte
		err := tx.QueryRow(ctx, `
			SELECT incident_id, evidence_event_ids
			FROM ot_incidents
			WHERE tenant_id = $1 AND correlation_rule = $2 AND asset_id = $3 AND status IN ('OPEN', 'ACKNOWLEDGED')
			ORDER BY first_seen_at ASC
			LIMIT 1
			FOR UPDATE
		`, ev.TenantID, rule, assetID).Scan(&existingID, &existingEvJSON)
		if err == nil {
			var evIDs []string
			_ = json.Unmarshal(existingEvJSON, &evIDs)
			found := false
			for _, id := range evIDs {
				if id == ev.EventID {
					found = true
					break
				}
			}
			if !found {
				evIDs = append(evIDs, ev.EventID)
			}
			mergedJSON, _ := json.Marshal(evIDs)
			if _, err := tx.Exec(ctx, `
				UPDATE ot_incidents
				SET evidence_event_ids = $3::jsonb,
				    first_seen_at = LEAST(first_seen_at, $4),
				    last_seen_at = GREATEST(last_seen_at, $4),
				    updated_at = NOW()
				WHERE tenant_id = $1 AND incident_id = $2
			`, ev.TenantID, existingID, string(mergedJSON), ev.OccurredAt); err != nil {
				return fmt.Errorf("update ot_incident: %w", err)
			}
		} else if err == pgx.ErrNoRows {
			incID := uuid.NewString()
			if _, err := tx.Exec(ctx, `
				INSERT INTO ot_incidents (
					incident_id, tenant_id, asset_id, correlation_rule, severity, status,
					evidence_event_ids, reason, first_seen_at, last_seen_at
				) VALUES ($1, $2, $3, $4, $5, 'OPEN', $6::jsonb, $7, $8, $8)
			`, incID, ev.TenantID, assetID, rule, sev, string(evIDsJSON), reason, ev.OccurredAt); err != nil {
				return fmt.Errorf("insert ot_incident: %w", err)
			}
		} else {
			return fmt.Errorf("query ot_incident: %w", err)
		}
	}

	if assetID != "" {
		assessID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(ev.TenantID+"|risk|"+RiskRuleVersion+"|"+assetID+"|"+ev.EventID)).String()
		if _, err := tx.Exec(ctx, `
			INSERT INTO ot_risk_assessments (
				assessment_id, tenant_id, asset_id, risk_score, risk_level,
				rule_version, factors, contributing_event_ids, reason, assessed_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9, $10)
			ON CONFLICT (tenant_id, assessment_id) DO NOTHING
		`, assessID, ev.TenantID, assetID, score, level, RiskRuleVersion, string(factorsJSON), string(evIDsJSON), reason, ev.OccurredAt); err != nil {
			return fmt.Errorf("insert ot_risk_assessment: %w", err)
		}
	}
	return nil
}

func ListOTIncidents(ctx context.Context, pool *pgxpool.Pool, tenantID string, limit, offset int) ([]OTIncident, error) {
	rows, err := pool.Query(ctx, `
		SELECT incident_id, tenant_id, asset_id, correlation_rule, severity, status, evidence_event_ids, reason, first_seen_at, last_seen_at
		FROM ot_incidents
		WHERE tenant_id = $1
		ORDER BY last_seen_at DESC
		LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OTIncident
	for rows.Next() {
		var r OTIncident
		var evJSON []byte
		if err := rows.Scan(&r.IncidentID, &r.TenantID, &r.AssetID, &r.CorrelationRule, &r.Severity, &r.Status, &evJSON, &r.Reason, &r.FirstSeenAt, &r.LastSeenAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(evJSON, &r.EvidenceEventIDs)
		out = append(out, r)
	}
	return out, rows.Err()
}

func ListOTRiskAssessments(ctx context.Context, pool *pgxpool.Pool, tenantID string, limit, offset int) ([]OTRiskAssessment, error) {
	rows, err := pool.Query(ctx, `
		SELECT assessment_id, tenant_id, asset_id, risk_score, risk_level, rule_version, factors, contributing_event_ids, reason, assessed_at
		FROM ot_risk_assessments
		WHERE tenant_id = $1
		ORDER BY assessed_at DESC
		LIMIT $2 OFFSET $3
	`, tenantID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OTRiskAssessment
	for rows.Next() {
		var r OTRiskAssessment
		var fJSON, evJSON []byte
		if err := rows.Scan(&r.AssessmentID, &r.TenantID, &r.AssetID, &r.RiskScore, &r.RiskLevel, &r.RuleVersion, &fJSON, &evJSON, &r.Reason, &r.AssessedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(fJSON, &r.Factors)
		_ = json.Unmarshal(evJSON, &r.ContributingEventIDs)
		out = append(out, r)
	}
	return out, rows.Err()
}

// TransitionOTIncidentStatus transitions an incident between OPEN, ACKNOWLEDGED, and RESOLVED
// and records an immutable operator audit entry.
func TransitionOTIncidentStatus(ctx context.Context, pool *pgxpool.Pool, tenantID, operatorID, incidentID, newStatus, reason string) error {
	newStatus = strings.ToUpper(strings.TrimSpace(newStatus))
	if (newStatus != "ACKNOWLEDGED" && newStatus != "RESOLVED") || incidentID == "" {
		return ErrOTInvalidTransition
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var prevStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM ot_incidents WHERE tenant_id = $1 AND incident_id = $2 FOR UPDATE`, tenantID, incidentID).Scan(&prevStatus)
	if err == pgx.ErrNoRows {
		return ErrOTResourceNotFound
	}
	if err != nil {
		return err
	}
	if prevStatus == "RESOLVED" {
		return ErrOTInvalidTransition
	}

	if _, err := tx.Exec(ctx, `
		UPDATE ot_incidents SET status = $3, updated_at = NOW()
		WHERE tenant_id = $1 AND incident_id = $2
	`, tenantID, incidentID, newStatus); err != nil {
		return err
	}

	if err := insertOTAuditTx(ctx, tx, tenantID, operatorID, "INCIDENT_TRANSITION", "ot_incident", incidentID, prevStatus, newStatus, reason); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
