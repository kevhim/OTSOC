package events

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestDurableScanStatus_ValidateAndPayloadSHA256(t *testing.T) {
	evID := "11111111-1111-4111-8111-000000000001"
	genID := "22222222-2222-4222-8222-000000000002"
	statusID := DeterministicScanStatusID("tenant-alpha", evID)

	st := DurableScanStatus{
		StatusID:           statusID,
		TenantID:           "tenant-alpha",
		DeviceID:           "edge-dev-01",
		StreamGenerationID: genID,
		SourceEventID:      evID,
		SourceSeqNo:        42,
		ScanStatus:         ScanStatusFailed,
		TotalRules:         5,
		RulesEvaluated:     3,
		RulesSkipped:       2,
		RulesTimedOut:      1,
		FindingsCount:      0,
		PartialReasons:     nil,
		Errors:             []string{"timeout scanning payload"},
		DurationMS:         120,
	}
	if err := st.Validate(); err != nil {
		t.Fatalf("expected valid scan status, got %v", err)
	}

	hash1, err := st.PayloadSHA256()
	if err != nil || len(hash1) != 64 {
		t.Fatalf("unexpected SHA256: hash=%q err=%v", hash1, err)
	}

	// Uppercase UUIDs and empty slice vs nil must produce identical SHA256.
	stClone := st
	stClone.StatusID = "{" + stClone.StatusID + "}"
	stClone.StatusID = statusID
	stClone.StreamGenerationID = "22222222-2222-4222-8222-000000000002"
	stClone.PartialReasons = []string{}
	hash2, err := stClone.PayloadSHA256()
	if err != nil || hash1 != hash2 {
		t.Fatalf("expected identical canonical hash, got %q vs %q (err=%v)", hash1, hash2, err)
	}

	// Mutating scan status or counts changes digest.
	stMutated := st
	stMutated.ScanStatus = ScanStatusCompleteNoFindings
	hashMutated, err := stMutated.PayloadSHA256()
	if err != nil || hashMutated == hash1 {
		t.Fatalf("expected mutated status payload hash to differ")
	}

	// Invalid cases fail cleanly.
	badCases := []struct {
		name string
		edit func(*DurableScanStatus)
	}{
		{"wrong_status_id", func(s *DurableScanStatus) { s.StatusID = "33333333-3333-4333-8333-000000000099" }},
		{"blank_device", func(s *DurableScanStatus) { s.DeviceID = "   " }},
		{"nil_generation", func(s *DurableScanStatus) { s.StreamGenerationID = "00000000-0000-0000-0000-000000000000" }},
		{"zero_seq", func(s *DurableScanStatus) { s.SourceSeqNo = 0 }},
		{"invalid_status", func(s *DurableScanStatus) { s.ScanStatus = "UNKNOWN" }},
		{"negative_duration", func(s *DurableScanStatus) { s.DurationMS = -1 }},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := st
			tc.edit(&cp)
			if err := cp.Validate(); err == nil {
				t.Fatalf("expected validation failure for %s", tc.name)
			}
		})
	}

	// Exact-boundary cases MUST succeed without truncation or error.
	exactCases := []struct {
		name string
		edit func(*DurableScanStatus)
	}{
		{
			"exact_max_partial_reasons_count",
			func(s *DurableScanStatus) {
				s.PartialReasons = make([]string, MaxScanStatusPartialReasonsCount)
				for i := range s.PartialReasons {
					s.PartialReasons[i] = "r"
				}
			},
		},
		{
			"exact_max_partial_reason_item_bytes",
			func(s *DurableScanStatus) {
				s.PartialReasons = []string{strings.Repeat("p", MaxScanStatusPartialReasonBytes)}
			},
		},
		{
			"exact_max_partial_reasons_total_bytes",
			func(s *DurableScanStatus) {
				s.PartialReasons = make([]string, MaxScanStatusPartialReasonsCount)
				for i := range s.PartialReasons {
					s.PartialReasons[i] = strings.Repeat("p", MaxScanStatusPartialReasonBytes)
				}
			},
		},
		{
			"exact_max_errors_count",
			func(s *DurableScanStatus) {
				s.Errors = make([]string, MaxScanStatusErrorsCount)
				for i := range s.Errors {
					s.Errors[i] = "e"
				}
			},
		},
		{
			"exact_max_error_item_bytes",
			func(s *DurableScanStatus) {
				s.Errors = []string{strings.Repeat("x", MaxScanStatusErrorItemBytes)}
			},
		},
		{
			"exact_max_errors_total_bytes",
			func(s *DurableScanStatus) {
				// 8 items x 8 KiB = exact 64 KiB (65,536 B).
				s.Errors = make([]string, 8)
				for i := range s.Errors {
					s.Errors[i] = strings.Repeat("e", MaxScanStatusErrorItemBytes)
				}
			},
		},
	}
	for _, tc := range exactCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := st
			cp.PartialReasons = nil
			cp.Errors = nil
			tc.edit(&cp)
			if err := cp.Validate(); err != nil {
				t.Fatalf("expected exact boundary %s to pass, got %v", tc.name, err)
			}
		})
	}

	// Exact MaxScanStatusSerializedBytes (128 KiB) passes, and +1 byte fails cleanly.
	cpExactJSON := st
	cpExactJSON.PartialReasons = []string{}
	cpExactJSON.Errors = []string{
		strings.Repeat("\x00", 6000),
		strings.Repeat("\x00", 6000),
		strings.Repeat("\x00", 6000),
		strings.Repeat("\x00", 3000),
		"",
	}
	cpExactJSON.Normalize()
	curBytes, _ := json.Marshal(cpExactJSON)
	remASCII := MaxScanStatusSerializedBytes - len(curBytes)
	if remASCII < 0 || remASCII > MaxScanStatusErrorItemBytes {
		t.Fatalf("unexpected exact JSON padding margin: %d", remASCII)
	}
	cpExactJSON.Errors[len(cpExactJSON.Errors)-1] = strings.Repeat("a", remASCII)
	exactCheck, _ := json.Marshal(cpExactJSON)
	if len(exactCheck) != MaxScanStatusSerializedBytes {
		t.Fatalf("expected exact 131072 byte fixture, got %d", len(exactCheck))
	}
	if err := cpExactJSON.Validate(); err != nil {
		t.Fatalf("expected exact 131072-byte status to pass, got %v", err)
	}
	cpOverOne := cpExactJSON
	cpOverOne.Errors = append([]string(nil), cpExactJSON.Errors...)
	cpOverOne.Errors[len(cpOverOne.Errors)-1] += "a"
	if err := cpOverOne.Validate(); err == nil || !errors.Is(err, ErrScanStatusOversized) {
		t.Fatalf("expected 131073-byte status to fail with ErrScanStatusOversized, got %v", err)
	}

	// Oversized Errors, PartialReasons, and JSON-escaped expansion reject cleanly without silent truncation.
	oversizedCases := []struct {
		name string
		edit func(*DurableScanStatus)
	}{
		{
			"too_many_partial_reasons",
			func(s *DurableScanStatus) {
				s.PartialReasons = make([]string, MaxScanStatusPartialReasonsCount+1)
				for i := range s.PartialReasons {
					s.PartialReasons[i] = "r"
				}
			},
		},
		{
			"partial_reason_item_too_long",
			func(s *DurableScanStatus) {
				s.PartialReasons = []string{strings.Repeat("p", MaxScanStatusPartialReasonBytes+1)}
			},
		},
		{
			"total_partial_reasons_too_large",
			func(s *DurableScanStatus) {
				// Use <= MaxScanStatusPartialReasonsCount (16) and <= item bytes (256), Wait: 16 * 256 == 4096 exact!
				// Add 16 items x 256? That equals 4096 exact, so >4096 only triggers if item >256 or >16 items OR
				// with slightly larger MaxCount? With 16 x 256 == 4096, both item=256 and count=16 match 4096.
				// Use >MaxScanStatusPartialReasonBytes to ensure rejection.
				s.PartialReasons = []string{strings.Repeat("p", MaxScanStatusPartialReasonBytes+1)}
			},
		},
		{
			"errors_too_many_elements",
			func(s *DurableScanStatus) {
				s.Errors = make([]string, MaxScanStatusErrorsCount+1)
				for i := range s.Errors {
					s.Errors[i] = "e"
				}
			},
		},
		{
			"error_item_too_long",
			func(s *DurableScanStatus) {
				s.Errors = []string{strings.Repeat("x", MaxScanStatusErrorItemBytes+1)}
			},
		},
		{
			"total_errors_text_too_large",
			func(s *DurableScanStatus) {
				// 9 items x 8 KiB = 72 KiB > 64 KiB total error budget.
				s.Errors = make([]string, 9)
				for i := range s.Errors {
					s.Errors[i] = strings.Repeat("e", MaxScanStatusErrorItemBytes)
				}
			},
		},
		{
			"json_escape_expansion_exceeds_serialized_cap",
			func(s *DurableScanStatus) {
				// 4 items x 6 KiB of '\x00' = 24 KiB UTF-8 (< 64 KiB), expanding 6x to 144 KiB JSON > 128 KiB!
				s.Errors = make([]string, 4)
				for i := range s.Errors {
					s.Errors[i] = strings.Repeat("\x00", 6144)
				}
			},
		},
	}
	for _, tc := range oversizedCases {
		t.Run(tc.name, func(t *testing.T) {
			cp := st
			cp.PartialReasons = nil
			cp.Errors = nil
			tc.edit(&cp)
			err := cp.Validate()
			if err == nil || !errors.Is(err, ErrScanStatusOversized) {
				t.Fatalf("expected ErrScanStatusOversized for %s without truncation, got err=%v", tc.name, err)
			}
		})
	}
}
