package otsensor

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
)

const ParserVersion = "otsensor-p6.1"

// EventType enumerates RedCyberFox passive OT sensor normalized event categories.
type EventType string

const (
	EventNetworkFlow           EventType = "network.flow"
	EventOTProtocolObservation EventType = "ot.protocol_observation"
	EventOTModbusTransaction   EventType = "ot.modbus_transaction"
	EventIDSAlert              EventType = "ids.alert"
	EventSensorHealth          EventType = "sensor.health"
)

// NormalizedEvent is the provenance-preserving passive OT sensor event contract.
type NormalizedEvent struct {
	EventID              string    `json:"event_id"`
	EventType            EventType `json:"event_type"`
	SensorID             string    `json:"sensor_id"`
	SiteID               string    `json:"site_id,omitempty"`
	ScenarioID           string    `json:"scenario_id,omitempty"`
	SourceIP             string    `json:"source_ip,omitempty"`
	SourcePort           uint16    `json:"source_port,omitempty"`
	DestinationIP        string    `json:"destination_ip,omitempty"`
	DestinationPort      uint16    `json:"destination_port,omitempty"`
	TransportProtocol    string    `json:"transport_protocol,omitempty"`
	ApplicationProtocol  string    `json:"application_protocol,omitempty"`
	OccurredAt           time.Time `json:"occurred_at"`
	ObservedAt           time.Time `json:"observed_at"`
	ProtocolFunctionCode *uint8    `json:"protocol_function_code,omitempty"`
	Direction            string    `json:"direction,omitempty"`
	Outcome              string    `json:"outcome,omitempty"`
	Severity             string    `json:"severity,omitempty"`
	EngineName           string    `json:"engine_name"`
	EngineVersion        string    `json:"engine_version"`
	SourcePCAP           string    `json:"source_pcap"`
	SourcePCAPSHA256     string    `json:"source_pcap_sha256"`
	RawRecordReference   string    `json:"raw_record_reference"`
	ParserVersion        string    `json:"parser_version"`
}

// ParseZeekConnJSON parses Zeek JSON-lines conn.log records into network.flow NormalizedEvents.
func ParseZeekConnJSON(path, sensorID, scenarioID, engineVersion, pcapName, pcapSHA256 string) ([]NormalizedEvent, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open zeek conn.log %s: %w", path, err)
	}
	defer f.Close()

	var out []NormalizedEvent
	now := time.Now().UTC()
	sc := bufio.NewScanner(f)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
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
			return nil, fmt.Errorf("zeek conn.log line %d: %w", lineNo, err)
		}
		sec := int64(rec.TS)
		nsec := int64((rec.TS - float64(sec)) * 1e9)
		out = append(out, NormalizedEvent{
			EventID:             uuid.New().String(),
			EventType:           EventNetworkFlow,
			SensorID:            sensorID,
			ScenarioID:          scenarioID,
			SourceIP:            rec.OrigH,
			SourcePort:          rec.OrigP,
			DestinationIP:       rec.RespH,
			DestinationPort:     rec.RespP,
			TransportProtocol:   rec.Proto,
			ApplicationProtocol: rec.Service,
			OccurredAt:          time.Unix(sec, nsec).UTC(),
			ObservedAt:          now,
			Outcome:             rec.ConnState,
			EngineName:          "zeek",
			EngineVersion:       engineVersion,
			SourcePCAP:          pcapName,
			SourcePCAPSHA256:    pcapSHA256,
			RawRecordReference:  fmt.Sprintf("zeek:conn.log:%d:%s", lineNo, rec.UID),
			ParserVersion:       ParserVersion,
		})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("scan zeek conn.log: %w", err)
	}
	return out, nil
}

// ParseSuricataEVE parses Suricata eve.json records into network.flow and ids.alert NormalizedEvents.
func ParseSuricataEVE(path, sensorID, scenarioID, engineVersion, pcapName, pcapSHA256 string) ([]NormalizedEvent, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open suricata eve.json %s: %w", path, err)
	}
	defer f.Close()

	var out []NormalizedEvent
	now := time.Now().UTC()
	sc := bufio.NewScanner(f)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rec struct {
			Timestamp string `json:"timestamp"`
			EventType string `json:"event_type"`
			SrcIP     string `json:"src_ip"`
			SrcPort   uint16 `json:"src_port"`
			DestIP    string `json:"dest_ip"`
			DestPort  uint16 `json:"dest_port"`
			Proto     string `json:"proto"`
			AppProto  string `json:"app_proto"`
			Alert     *struct {
				Signature string `json:"signature"`
				Severity  int    `json:"severity"`
			} `json:"alert"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return nil, fmt.Errorf("suricata eve.json line %d: %w", lineNo, err)
		}
		var et EventType
		var sev string
		switch rec.EventType {
		case "flow":
			et = EventNetworkFlow
		case "alert":
			et = EventIDSAlert
			if rec.Alert != nil {
				sev = fmt.Sprintf("%d", rec.Alert.Severity)
			}
		default:
			continue
		}
		occ, err := time.Parse(time.RFC3339Nano, rec.Timestamp)
		if err != nil {
			occ = now
		}
		out = append(out, NormalizedEvent{
			EventID:             uuid.New().String(),
			EventType:           et,
			SensorID:            sensorID,
			ScenarioID:          scenarioID,
			SourceIP:            rec.SrcIP,
			SourcePort:          rec.SrcPort,
			DestinationIP:       rec.DestIP,
			DestinationPort:     rec.DestPort,
			TransportProtocol:   strings.ToLower(rec.Proto),
			ApplicationProtocol: rec.AppProto,
			OccurredAt:          occ.UTC(),
			ObservedAt:          now,
			Severity:            sev,
			EngineName:          "suricata",
			EngineVersion:       engineVersion,
			SourcePCAP:          pcapName,
			SourcePCAPSHA256:    pcapSHA256,
			RawRecordReference:  fmt.Sprintf("suricata:eve.json:%d:%s", lineNo, rec.EventType),
			ParserVersion:       ParserVersion,
		})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("scan suricata eve.json: %w", err)
	}
	return out, nil
}
