package otsensor

import (
	"testing"
)

func TestParseZeekModbusLineToCanonical_ReqRespAndErrors(t *testing.T) {
	reqLine := `{"ts":1798370570.954801,"uid":"CPZXIcODvIVKEybp1","id.orig_h":"172.28.10.40","id.orig_p":40216,"id.resp_h":"172.28.10.10","id.resp_p":5020,"tid":3,"unit":1,"func":"WRITE_SINGLE_REGISTER","pdu_type":"REQ"}`
	ev, emit, err := ParseZeekModbusLineToCanonical(reqLine, "otsensor-01", "ot-tenant", "ot-site", "gen1", 100)
	if err != nil || !emit {
		t.Fatalf("expected valid REQ, got emit=%v err=%v", emit, err)
	}
	if ev.Category != "ot.modbus" || ev.Source != "zeek" || ev.Metadata["direction"] != "request" || ev.Metadata["function_code"] != 6 {
		t.Fatalf("unexpected REQ event: %+v", ev)
	}

	respLine := `{"ts":1798370570.955076,"uid":"CPZXIcODvIVKEybp1","id.orig_h":"172.28.10.40","id.orig_p":40216,"id.resp_h":"172.28.10.10","id.resp_p":5020,"tid":3,"unit":1,"func":"WRITE_SINGLE_REGISTER","pdu_type":"RESP"}`
	ev2, emit2, err2 := ParseZeekModbusLineToCanonical(respLine, "otsensor-01", "ot-tenant", "ot-site", "gen1", 200)
	if err2 != nil || !emit2 {
		t.Fatalf("expected valid RESP, got emit=%v err=%v", emit2, err2)
	}
	if ev2.Metadata["direction"] != "response" || ev2.EventID == ev.EventID {
		t.Fatalf("unexpected RESP event: %+v", ev2)
	}

	// Malformed JSON
	if _, _, err := ParseZeekModbusLineToCanonical(`{bad`, "otsensor-01", "ot-tenant", "ot-site", "gen1", 300); err == nil {
		t.Fatal("expected error for malformed JSON")
	}
	// Missing required fields
	if _, _, err := ParseZeekModbusLineToCanonical(`{"ts":1798370570.1,"func":"READ_COILS"}`, "otsensor-01", "ot-tenant", "ot-site", "gen1", 400); err == nil {
		t.Fatal("expected error for missing tid/unit")
	}
	// Malformed timestamp (0)
	if _, _, err := ParseZeekModbusLineToCanonical(`{"ts":0,"tid":1,"unit":1,"func":"READ_COILS","pdu_type":"REQ"}`, "otsensor-01", "ot-tenant", "ot-site", "gen1", 500); err == nil {
		t.Fatal("expected error for zero timestamp")
	}
}
