package otsensor

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"redcyberfox/pkg/events"
)

const maxLogLineBytes = 64 * 1024

// SourceCheckpoint durably tracks the last committed offset for a sensor log file.
type SourceCheckpoint struct {
	Engine       string    `json:"engine"`
	LogPath      string    `json:"log_path"`
	GenerationID string    `json:"generation_id"`
	Offset       int64     `json:"offset"`
	LastEventID  string    `json:"last_event_id,omitempty"`
	UpdatedAt    time.Time `json:"updated_at"`
	Rejected     int64     `json:"rejected"`
	LastError    string    `json:"last_error,omitempty"`
}

// LoadCheckpoint reads a durable checkpoint from disk, returning a zero checkpoint if absent.
func LoadCheckpoint(path string) (SourceCheckpoint, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return SourceCheckpoint{}, nil
	}
	if err != nil {
		return SourceCheckpoint{}, err
	}
	var cp SourceCheckpoint
	if err := json.Unmarshal(data, &cp); err != nil {
		return SourceCheckpoint{}, err
	}
	return cp, nil
}

// SaveCheckpoint atomically persists cp to disk via temp file + rename.
func SaveCheckpoint(path string, cp SourceCheckpoint) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ParseSuricataTimestamp parses Suricata timestamps with or without a colon in the UTC offset.
func ParseSuricataTimestamp(raw string) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, fmt.Errorf("empty suricata timestamp")
	}
	for _, layout := range []string{
		time.RFC3339Nano,
		"2006-01-02T15:04:05.999999999-0700",
		"2006-01-02T15:04:05-0700",
	} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid suricata timestamp %q", raw)
}

// ParseZeekTimestamp parses a numeric Zeek epoch timestamp.
func ParseZeekTimestamp(ts float64) (time.Time, error) {
	if math.IsNaN(ts) || math.IsInf(ts, 0) || ts <= 0 {
		return time.Time{}, fmt.Errorf("invalid zeek timestamp %v", ts)
	}
	sec := int64(ts)
	nsec := int64((ts - float64(sec)) * 1e9)
	return time.Unix(sec, nsec).UTC(), nil
}

// MapSuricataSeverity maps Suricata numeric severity (1=high..3+=low) to canonical severity.
func MapSuricataSeverity(s int) string {
	switch s {
	case 1:
		return "CRITICAL"
	case 2:
		return "WARNING"
	default:
		return "INFO"
	}
}

// DeterministicEventID derives a stable UUIDv5 from sensor, engine, generation, and byte offset.
func DeterministicEventID(sensorID, engine, genID string, offset int64) string {
	key := sensorID + "|" + engine + "|" + genID + "|" + strconv.FormatInt(offset, 10)
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(key)).String()
}

// ParseZeekLineToCanonical converts one Zeek conn.log JSON line into a validated CanonicalEvent.
func ParseZeekLineToCanonical(line, sensorID, tenantID, siteID, genID string, offset int64) (events.CanonicalEvent, error) {
	var rec struct {
		TS        float64 `json:"ts"`
		UID       string  `json:"uid"`
		OrigH     string  `json:"id.orig_h"`
		OrigP     uint16  `json:"id.orig_p"`
		RespH     string  `json:"id.resp_h"`
		RespP     uint16  `json:"id.resp_p"`
		Proto     string  `json:"proto"`
		Service   string  `json:"service"`
		ConnState string  `json:"conn_state"`
	}
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		return events.CanonicalEvent{}, fmt.Errorf("zeek json: %w", err)
	}
	occ, err := ParseZeekTimestamp(rec.TS)
	if err != nil {
		return events.CanonicalEvent{}, err
	}
	ev := events.CanonicalEvent{
		SchemaVersion: "1.0.0",
		EventID:       DeterministicEventID(sensorID, "zeek", genID, offset),
		TenantID:      tenantID,
		SiteID:        siteID,
		OccurredAt:    occ,
		Source:        "zeek",
		Category:      "network.flow",
		Action:        "conn_" + rec.ConnState,
		Severity:      "INFO",
		Metadata: map[string]any{
			"sensor_id":     sensorID,
			"uid":           rec.UID,
			"src_ip":        rec.OrigH,
			"src_port":      rec.OrigP,
			"dst_ip":        rec.RespH,
			"dst_port":      rec.RespP,
			"proto":         rec.Proto,
			"service":       rec.Service,
			"conn_state":    rec.ConnState,
			"source_offset": offset,
		},
	}
	if err := ev.Validate(); err != nil {
		return events.CanonicalEvent{}, err
	}
	return ev, nil
}

// ParseSuricataLineToCanonical converts one Suricata eve.json line (flow or alert) into CanonicalEvent.
// ParseZeekModbusLineToCanonical converts one Zeek modbus.log JSON line into a validated ot.modbus CanonicalEvent.
func ParseZeekModbusLineToCanonical(line, sensorID, tenantID, siteID, genID string, offset int64) (events.CanonicalEvent, bool, error) {
	var rec struct {
		TS        float64 `json:"ts"`
		UID       string  `json:"uid"`
		OrigH     string  `json:"id.orig_h"`
		OrigP     uint16  `json:"id.orig_p"`
		RespH     string  `json:"id.resp_h"`
		RespP     uint16  `json:"id.resp_p"`
		TID       *int    `json:"tid"`
		Unit      *int    `json:"unit"`
		Func      string  `json:"func"`
		PDUType   string  `json:"pdu_type"`
		Exception string  `json:"exception"`
	}
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		return events.CanonicalEvent{}, false, fmt.Errorf("zeek modbus json: %w", err)
	}
	if rec.TID == nil || rec.Unit == nil || rec.Func == "" {
		return events.CanonicalEvent{}, false, fmt.Errorf("zeek modbus missing required fields")
	}
	fc, ok := zeekModbusFuncCode(rec.Func)
	if !ok {
		return events.CanonicalEvent{}, false, fmt.Errorf("zeek modbus unknown func %q", rec.Func)
	}
	occ, err := ParseZeekTimestamp(rec.TS)
	if err != nil {
		return events.CanonicalEvent{}, false, err
	}
	dir := "request"
	action := "modbus_request"
	if rec.PDUType == "RESP" {
		dir = "response"
		action = "modbus_response"
	}
	sev := "INFO"
	if rec.Exception != "" {
		sev = "LOW"
		fc |= 0x80
	}
	ev := events.CanonicalEvent{
		EventID:       DeterministicEventID("zeek_modbus", sensorID, genID, offset),
		SchemaVersion: "1.0.0",
		TenantID:      tenantID,
		SiteID:        siteID,
		Source:        "zeek",
		Category:      "ot.modbus",
		Severity:      sev,
		Action:        action,
		OccurredAt:    occ,
		Metadata: map[string]any{
			"sensor_id":     sensorID,
			"uid":           rec.UID,
			"src_ip":        rec.OrigH,
			"src_port":      rec.OrigP,
			"dst_ip":        rec.RespH,
			"dst_port":      rec.RespP,
			"tx_id":         *rec.TID,
			"unit_id":       *rec.Unit,
			"function_code": fc,
			"function_name": rec.Func,
			"direction":     dir,
			"pdu_type":      rec.PDUType,
			"exception":     rec.Exception,
			"source_offset": offset,
		},
	}
	if err := ev.Validate(); err != nil {
		return events.CanonicalEvent{}, false, err
	}
	return ev, true, nil
}

func zeekModbusFuncCode(name string) (int, bool) {
	switch strings.ToUpper(strings.TrimSpace(name)) {
	case "READ_COILS":
		return 1, true
	case "READ_DISCRETE_INPUTS":
		return 2, true
	case "READ_HOLDING_REGISTERS":
		return 3, true
	case "READ_INPUT_REGISTERS":
		return 4, true
	case "WRITE_SINGLE_COIL":
		return 5, true
	case "WRITE_SINGLE_REGISTER":
		return 6, true
	case "WRITE_MULTIPLE_COILS":
		return 15, true
	case "WRITE_MULTIPLE_REGISTERS":
		return 16, true
	case "MASK_WRITE_REGISTER":
		return 22, true
	case "READ_WRITE_MULTIPLE_REGISTERS":
		return 23, true
	default:
		return 0, false
	}
}

func ParseSuricataLineToCanonical(line, sensorID, tenantID, siteID, genID string, offset int64) (events.CanonicalEvent, bool, error) {
	var rec struct {
		Timestamp string `json:"timestamp"`
		EventType string `json:"event_type"`
		FlowID    int64  `json:"flow_id"`
		SrcIP     string `json:"src_ip"`
		SrcPort   uint16 `json:"src_port"`
		DestIP    string `json:"dest_ip"`
		DestPort  uint16 `json:"dest_port"`
		Proto     string `json:"proto"`
		AppProto  string `json:"app_proto"`
		Alert     *struct {
			Signature   string `json:"signature"`
			SignatureID int    `json:"signature_id"`
			Rev         int    `json:"rev"`
			Gid         int    `json:"gid"`
			Category    string `json:"category"`
			Severity    int    `json:"severity"`
		} `json:"alert"`
	}
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		return events.CanonicalEvent{}, false, fmt.Errorf("suricata json: %w", err)
	}
	if rec.EventType != "flow" && rec.EventType != "alert" {
		return events.CanonicalEvent{}, false, nil
	}
	occ, err := ParseSuricataTimestamp(rec.Timestamp)
	if err != nil {
		return events.CanonicalEvent{}, false, err
	}

	cat := "network.flow"
	sev := "INFO"
	action := "flow"
	meta := map[string]any{
		"sensor_id":     sensorID,
		"flow_id":       rec.FlowID,
		"src_ip":        rec.SrcIP,
		"src_port":      rec.SrcPort,
		"dst_ip":        rec.DestIP,
		"dst_port":      rec.DestPort,
		"proto":         strings.ToLower(rec.Proto),
		"app_proto":     rec.AppProto,
		"source_offset": offset,
	}
	if rec.EventType == "alert" && rec.Alert != nil {
		cat = "ids.alert"
		sev = MapSuricataSeverity(rec.Alert.Severity)
		action = rec.Alert.Signature
		meta["signature_id"] = rec.Alert.SignatureID
		meta["signature_rev"] = rec.Alert.Rev
		meta["gid"] = rec.Alert.Gid
		meta["alert_category"] = rec.Alert.Category
		meta["suricata_severity"] = rec.Alert.Severity
	}

	ev := events.CanonicalEvent{
		SchemaVersion: "1.0.0",
		EventID:       DeterministicEventID(sensorID, "suricata", genID, offset),
		TenantID:      tenantID,
		SiteID:        siteID,
		OccurredAt:    occ,
		Source:        "suricata",
		Category:      cat,
		Action:        action,
		Severity:      sev,
		Metadata:      meta,
	}
	if err := ev.Validate(); err != nil {
		return events.CanonicalEvent{}, false, err
	}
	return ev, true, nil
}

// StreamLogOnce reads complete lines from logPath starting at cp.Offset, invokes onEvent,
// and updates cp only after onEvent succeeds. Handles truncation/rotation and partial lines.
func StreamLogOnce(
	logPath, checkpointPath, engine, sensorID, tenantID, siteID string,
	onEvent func(events.CanonicalEvent) error,
) (SourceCheckpoint, error) {
	cp, err := LoadCheckpoint(checkpointPath)
	if err != nil {
		return cp, err
	}
	cp.Engine = engine
	cp.LogPath = logPath

	f, err := os.Open(logPath)
	if err != nil {
		return cp, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return cp, err
	}
	if cp.GenerationID == "" || info.Size() < cp.Offset {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", logPath, time.Now().UnixNano())))
		cp.GenerationID = hex.EncodeToString(sum[:8])
		cp.Offset = 0
	}

	if _, err := f.Seek(cp.Offset, io.SeekStart); err != nil {
		return cp, err
	}

	reader := bufio.NewReaderSize(f, maxLogLineBytes)
	for {
		lineStart := cp.Offset
		line, err := reader.ReadString('\n')
		if err != nil && err != io.EOF {
			return cp, err
		}
		if err == io.EOF && !strings.HasSuffix(line, "\n") {
			// Partial final line: do not advance offset until newline arrives.
			break
		}
		trimmed := strings.TrimSpace(line)
		nextOffset := lineStart + int64(len(line))
		if trimmed != "" {
			var ev events.CanonicalEvent
			var emit bool
			var parseErr error
			if engine == "zeek" {
				ev, parseErr = ParseZeekLineToCanonical(trimmed, sensorID, tenantID, siteID, cp.GenerationID, lineStart)
				emit = parseErr == nil
			} else if engine == "zeek_modbus" {
				ev, emit, parseErr = ParseZeekModbusLineToCanonical(trimmed, sensorID, tenantID, siteID, cp.GenerationID, lineStart)
			} else {
				ev, emit, parseErr = ParseSuricataLineToCanonical(trimmed, sensorID, tenantID, siteID, cp.GenerationID, lineStart)
			}
			if parseErr != nil {
				cp.Rejected++
				cp.LastError = parseErr.Error()
			} else if emit {
				if cbErr := onEvent(ev); cbErr != nil {
					return cp, cbErr
				}
				cp.LastEventID = ev.EventID
			}
		}
		cp.Offset = nextOffset
		cp.UpdatedAt = time.Now().UTC()
		if saveErr := SaveCheckpoint(checkpointPath, cp); saveErr != nil {
			return cp, saveErr
		}
		if err == io.EOF {
			break
		}
	}
	return cp, nil
}
