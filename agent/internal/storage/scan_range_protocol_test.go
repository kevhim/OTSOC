package storage

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

type v2RangeReq struct {
	RangeID            string `json:"range_id"`
	TenantID           string `json:"tenant_id"`
	DeviceID           string `json:"device_id"`
	StreamGenerationID string `json:"stream_generation_id"`
	StartSeq           uint64 `json:"start_seq"`
	EndSeq             uint64 `json:"end_seq"`
}

type v2RangeResp struct {
	AcceptedRanges [][2]uint64 `json:"accepted_ranges"`
	PendingRanges  [][2]uint64 `json:"pending_ranges"`
}

func TestCandidateB_V2RangeTransportAndPartialACK(t *testing.T) {
	var mu sync.Mutex
	seen := make(map[string]bool)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/scan-status-ranges" {
			var req v2RangeReq
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			seen[req.RangeID] = true
			mu.Unlock()
			// Simulate partial acceptance: [1..60] accepted, [61..100] pending retry.
			resp := v2RangeResp{
				AcceptedRanges: [][2]uint64{{req.StartSeq, 60}},
				PendingRanges:  [][2]uint64{{61, req.EndSeq}},
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	reqBody, _ := json.Marshal(v2RangeReq{
		RangeID:            fmt.Sprintf("t1:d1:g1:%d-%d", 1, 100),
		TenantID:           "t1",
		DeviceID:           "d1",
		StreamGenerationID: "g1",
		StartSeq:           1,
		EndSeq:             100,
	})
	resp, err := http.Post(srv.URL+"/v2/scan-status-ranges", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		t.Fatalf("POST v2: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	var out v2RangeResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.AcceptedRanges) != 1 || out.AcceptedRanges[0] != [2]uint64{1, 60} {
		t.Fatalf("unexpected accepted ranges: %+v", out.AcceptedRanges)
	}
	if len(out.PendingRanges) != 1 || out.PendingRanges[0] != [2]uint64{61, 100} {
		t.Fatalf("unexpected pending ranges: %+v", out.PendingRanges)
	}
}
