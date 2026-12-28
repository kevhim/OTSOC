package otsensor

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"redcyberfox/pkg/events"
)

const (
	dltEN10MB    uint32 = 1
	dltLinuxSLL  uint32 = 113
	dltLinuxSLL2 uint32 = 276
)

// ModbusObservation represents a single passively observed Modbus TCP MBAP frame.
type ModbusObservation struct {
	Timestamp    time.Time
	SrcIP        string
	DstIP        string
	SrcPort      uint16
	DstPort      uint16
	TxID         uint16
	UnitID       uint8
	FunctionCode uint8
	IsRequest    bool
}

// ParseModbusPCAP reads a libpcap file offline (EN10MB, LINUX_SLL, or LINUX_SLL2)
// and returns the PCAP SHA-256 hex digest alongside all valid Modbus TCP MBAP observations.
func ParseModbusPCAP(path string) (string, []ModbusObservation, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", nil, fmt.Errorf("read pcap %s: %w", path, err)
	}
	if len(data) < 24 {
		return "", nil, fmt.Errorf("pcap %s too short (%d bytes)", path, len(data))
	}

	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])

	var bo binary.ByteOrder
	switch {
	case data[0] == 0xd4 && data[1] == 0xc3 && data[2] == 0xb2 && data[3] == 0xa1:
		bo = binary.LittleEndian
	case data[0] == 0xa1 && data[1] == 0xb2 && data[2] == 0xc3 && data[3] == 0xd4:
		bo = binary.BigEndian
	default:
		return "", nil, fmt.Errorf("unsupported pcap magic %x", data[:4])
	}

	linkType := bo.Uint32(data[20:24])
	if linkType != dltEN10MB && linkType != dltLinuxSLL && linkType != dltLinuxSLL2 {
		return "", nil, fmt.Errorf("unsupported linktype %d", linkType)
	}

	var out []ModbusObservation
	off := 24
	for off+16 <= len(data) {
		tsSec := bo.Uint32(data[off : off+4])
		tsUsec := bo.Uint32(data[off+4 : off+8])
		inclLen := int(bo.Uint32(data[off+8 : off+12]))
		off += 16
		if inclLen < 0 || off+inclLen > len(data) {
			break
		}
		pkt := data[off : off+inclLen]
		off += inclLen

		ethertype, l3Off := parseLinkLayer(pkt, linkType)
		if ethertype != 0x0800 || len(pkt) < l3Off+20 {
			continue
		}
		ihl := int(pkt[l3Off]&0x0F) * 4
		if ihl < 20 || len(pkt) < l3Off+ihl+20 {
			continue
		}
		if pkt[l3Off+9] != 6 { // TCP
			continue
		}

		srcIP := fmt.Sprintf("%d.%d.%d.%d", pkt[l3Off+12], pkt[l3Off+13], pkt[l3Off+14], pkt[l3Off+15])
		dstIP := fmt.Sprintf("%d.%d.%d.%d", pkt[l3Off+16], pkt[l3Off+17], pkt[l3Off+18], pkt[l3Off+19])
		l4Off := l3Off + ihl
		srcPort := binary.BigEndian.Uint16(pkt[l4Off : l4Off+2])
		dstPort := binary.BigEndian.Uint16(pkt[l4Off+2 : l4Off+4])
		tcpHdrLen := int((pkt[l4Off+12]>>4)&0x0F) * 4
		if tcpHdrLen < 20 || len(pkt) < l4Off+tcpHdrLen {
			continue
		}
		if srcPort != 5020 && dstPort != 5020 && srcPort != 502 && dstPort != 502 {
			continue
		}

		payload := pkt[l4Off+tcpHdrLen:]
		ts := time.Unix(int64(tsSec), int64(tsUsec)*1000).UTC()
		for pOff := 0; pOff+8 <= len(payload); {
			txID := binary.BigEndian.Uint16(payload[pOff : pOff+2])
			protoID := binary.BigEndian.Uint16(payload[pOff+2 : pOff+4])
			mbapLen := int(binary.BigEndian.Uint16(payload[pOff+4 : pOff+6]))
			if protoID != 0 || mbapLen < 2 || pOff+6+mbapLen > len(payload) {
				break
			}
			unitID := payload[pOff+6]
			fc := payload[pOff+7]
			out = append(out, ModbusObservation{
				Timestamp:    ts,
				SrcIP:        srcIP,
				DstIP:        dstIP,
				SrcPort:      srcPort,
				DstPort:      dstPort,
				TxID:         txID,
				UnitID:       unitID,
				FunctionCode: fc,
				IsRequest:    dstPort == 5020 || dstPort == 502,
			})
			pOff += 6 + mbapLen
		}
	}

	return digest, out, nil
}

func parseLinkLayer(pkt []byte, linkType uint32) (uint16, int) {
	switch linkType {
	case dltEN10MB:
		if len(pkt) < 14 {
			return 0, 0
		}
		et := binary.BigEndian.Uint16(pkt[12:14])
		off := 14
		for (et == 0x8100 || et == 0x88A8) && len(pkt) >= off+4 {
			et = binary.BigEndian.Uint16(pkt[off+2 : off+4])
			off += 4
		}
		return et, off
	case dltLinuxSLL:
		if len(pkt) < 16 {
			return 0, 0
		}
		return binary.BigEndian.Uint16(pkt[14:16]), 16
	case dltLinuxSLL2:
		if len(pkt) < 20 {
			return 0, 0
		}
		return binary.BigEndian.Uint16(pkt[0:2]), 20
	default:
		return 0, 0
	}
}

// NormalizeObservations converts passive Modbus observations into CanonicalEvents.
func NormalizeObservations(tenantID, siteID string, obs []ModbusObservation, startSeq int64) []events.CanonicalEvent {
	out := make([]events.CanonicalEvent, 0, len(obs))
	for i, o := range obs {
		sev := "INFO"
		if o.FunctionCode == 5 || o.FunctionCode == 6 || o.FunctionCode == 15 || o.FunctionCode == 16 {
			sev = "WARNING"
		}
		dir := "response"
		if o.IsRequest {
			dir = "request"
		}
		out = append(out, events.CanonicalEvent{
			SchemaVersion: "1.0.0",
			EventID:       uuid.New().String(),
			TenantID:      tenantID,
			SiteID:        siteID,
			SeqNo:         startSeq + int64(i),
			OccurredAt:    o.Timestamp,
			Source:        "passive-ot-sensor",
			Category:      "ot.modbus",
			Action:        fmt.Sprintf("modbus_fc_%02d", o.FunctionCode),
			Severity:      sev,
			Metadata: map[string]any{
				"src_ip":        o.SrcIP,
				"dst_ip":        o.DstIP,
				"src_port":      o.SrcPort,
				"dst_port":      o.DstPort,
				"tx_id":         o.TxID,
				"unit_id":       o.UnitID,
				"function_code": o.FunctionCode,
				"direction":     dir,
			},
		})
	}
	return out
}
