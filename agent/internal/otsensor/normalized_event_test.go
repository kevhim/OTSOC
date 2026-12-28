package otsensor

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseZeekConnJSON_And_SuricataEVE(t *testing.T) {
	dir := t.TempDir()

	zeekPath := filepath.Join(dir, "conn.log")
	zeekData := `{"ts":1700000000.123456,"uid":"C123","id.orig_h":"172.28.20.20","id.orig_p":45000,"id.resp_h":"172.28.20.10","id.resp_p":5020,"proto":"tcp","service":"modbus","conn_state":"SF"}` + "\n"
	if err := os.WriteFile(zeekPath, []byte(zeekData), 0o600); err != nil {
		t.Fatal(err)
	}

	zeekEvs, err := ParseZeekConnJSON(zeekPath, "sensor-1", "S5-N1", "6.0.4", "S5-N1.pcap", "deadbeef")
	if err != nil {
		t.Fatalf("ParseZeekConnJSON failed: %v", err)
	}
	if len(zeekEvs) != 1 || zeekEvs[0].EventType != EventNetworkFlow || zeekEvs[0].EngineName != "zeek" || zeekEvs[0].SourceIP != "172.28.20.20" {
		t.Fatalf("unexpected zeek events: %+v", zeekEvs)
	}

	evePath := filepath.Join(dir, "eve.json")
	eveData := `{"timestamp":"2026-12-27T06:13:00.000000+0000","event_type":"flow","src_ip":"172.28.20.20","src_port":45000,"dest_ip":"172.28.20.10","dest_port":5020,"proto":"TCP","app_proto":"modbus"}` + "\n" +
		`{"timestamp":"2026-12-27T06:13:01.000000+0000","event_type":"alert","src_ip":"172.28.20.20","src_port":45000,"dest_ip":"172.28.20.10","dest_port":5020,"proto":"TCP","alert":{"signature":"ET SCADA Modbus","severity":2}}` + "\n"
	if err := os.WriteFile(evePath, []byte(eveData), 0o600); err != nil {
		t.Fatal(err)
	}

	suriEvs, err := ParseSuricataEVE(evePath, "sensor-1", "S5-N1", "7.0.8", "S5-N1.pcap", "deadbeef")
	if err != nil {
		t.Fatalf("ParseSuricataEVE failed: %v", err)
	}
	if len(suriEvs) != 2 || suriEvs[0].EventType != EventNetworkFlow || suriEvs[1].EventType != EventIDSAlert || suriEvs[1].Severity != "2" {
		t.Fatalf("unexpected suricata events: %+v", suriEvs)
	}
}

func TestParseRealEngineOutputs_Phase5Fixtures(t *testing.T) {
	zeekConn := filepath.Join("..", "..", "..", "sensor", "output", "zeek", "S5-N1", "conn.log")
	if _, err := os.Stat(zeekConn); os.IsNotExist(err) {
		t.Skip("real Zeek S5-N1 conn.log not present")
	}
	evs, err := ParseZeekConnJSON(zeekConn, "sensor-p61", "S5-N1", "6.0", "S5-N1.pcap", "70c9c8b8082813ff452204db2c0b7cd97b1861d93a895ef851883adf341bda79")
	if err != nil {
		t.Fatalf("ParseZeekConnJSON real S5-N1 failed: %v", err)
	}
	if len(evs) == 0 {
		t.Fatalf("expected >= 1 NormalizedEvent from real Zeek S5-N1 conn.log")
	}
	for _, ev := range evs {
		if ev.EventType != EventNetworkFlow || ev.EngineName != "zeek" || ev.SourcePCAP != "S5-N1.pcap" {
			t.Fatalf("unexpected NormalizedEvent: %+v", ev)
		}
	}
}
