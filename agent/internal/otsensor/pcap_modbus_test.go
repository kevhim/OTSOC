package otsensor

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func buildTestPCAP(linkType uint32, linkHdr []byte, fc uint8) []byte {
	mbap := make([]byte, 12)
	binary.BigEndian.PutUint16(mbap[0:2], 1)
	binary.BigEndian.PutUint16(mbap[2:4], 0)
	binary.BigEndian.PutUint16(mbap[4:6], 6)
	mbap[6] = 1
	mbap[7] = fc

	tcp := make([]byte, 20)
	binary.BigEndian.PutUint16(tcp[0:2], 45000)
	binary.BigEndian.PutUint16(tcp[2:4], 5020)
	tcp[12] = 5 << 4
	tcp = append(tcp, mbap...)

	ip := make([]byte, 20)
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:4], uint16(20+len(tcp)))
	ip[8] = 64
	ip[9] = 6
	copy(ip[12:16], []byte{172, 28, 20, 20})
	copy(ip[16:20], []byte{172, 28, 20, 10})

	pkt := append(append([]byte{}, linkHdr...), append(ip, tcp...)...)

	ghdr := make([]byte, 24)
	binary.LittleEndian.PutUint32(ghdr[0:4], 0xa1b2c3d4)
	binary.LittleEndian.PutUint16(ghdr[4:6], 2)
	binary.LittleEndian.PutUint16(ghdr[6:8], 4)
	binary.LittleEndian.PutUint32(ghdr[16:20], 65535)
	binary.LittleEndian.PutUint32(ghdr[20:24], linkType)

	phdr := make([]byte, 16)
	binary.LittleEndian.PutUint32(phdr[0:4], 1700000000)
	binary.LittleEndian.PutUint32(phdr[8:12], uint32(len(pkt)))
	binary.LittleEndian.PutUint32(phdr[12:16], uint32(len(pkt)))

	return append(append(ghdr, phdr...), pkt...)
}

func TestParseModbusPCAP_LinkTypesAndNormalize(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name string
		lt   uint32
		hdr  []byte
		fc   uint8
		sev  string
	}{
		{"en10mb.pcap", dltEN10MB, append(make([]byte, 12), 0x08, 0x00), 3, "INFO"},
		{"sll.pcap", dltLinuxSLL, append(make([]byte, 14), 0x08, 0x00), 6, "WARNING"},
		{"sll2.pcap", dltLinuxSLL2, append([]byte{0x08, 0x00}, make([]byte, 18)...), 5, "WARNING"},
	}

	for _, tc := range cases {
		p := filepath.Join(dir, tc.name)
		if err := os.WriteFile(p, buildTestPCAP(tc.lt, tc.hdr, tc.fc), 0o600); err != nil {
			t.Fatal(err)
		}
		digest, obs, err := ParseModbusPCAP(p)
		if err != nil {
			t.Fatalf("%s: ParseModbusPCAP failed: %v", tc.name, err)
		}
		if len(digest) != 64 || len(obs) != 1 || obs[0].FunctionCode != tc.fc {
			t.Fatalf("%s: unexpected result digest=%q obs=%+v", tc.name, digest, obs)
		}
		evs := NormalizeObservations("ot-tenant", "ot-site", obs, 1)
		if len(evs) != 1 || evs[0].Severity != tc.sev || evs[0].Source != "passive-ot-sensor" {
			t.Fatalf("%s: unexpected normalized event %+v", tc.name, evs)
		}
	}
}

func TestParseModbusPCAP_Phase5Fixtures(t *testing.T) {
	pcapPath := filepath.Join("..", "..", "..", "lab", "artifacts", "pcap", "p54-final-qual-v3-1", "S5-N1.pcap")
	if _, err := os.Stat(pcapPath); os.IsNotExist(err) {
		t.Skip("Phase 5 PCAP fixture not present")
	}
	digest, obs, err := ParseModbusPCAP(pcapPath)
	if err != nil {
		t.Fatalf("ParseModbusPCAP S5-N1 failed: %v", err)
	}
	if len(obs) != 12 {
		t.Fatalf("expected 12 Modbus observations in S5-N1.pcap, got %d (sha256=%s)", len(obs), digest)
	}
	evs := NormalizeObservations("ot-tenant", "ot-site", obs, 1)
	if len(evs) != 12 {
		t.Fatalf("expected 12 normalized events, got %d", len(evs))
	}
}
