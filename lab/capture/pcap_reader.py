"""Offline PCAP reader, SHA-256 verifier, and Modbus TCP MBAP parser (P5.4)."""

import hashlib
import struct
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

DLT_EN10MB = 1
DLT_LINUX_SLL = 113
DLT_LINUX_SLL2 = 276


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_pcap_integrity(path: Path, expected_sha256: str) -> bool:
    return sha256_file(path) == expected_sha256


def _parse_link_layer(pkt: bytes, linktype: int) -> Tuple[Optional[int], int]:
    """Return (ethertype, l3_offset) for EN10MB, LINUX_SLL, or LINUX_SLL2."""
    if linktype == DLT_EN10MB:
        if len(pkt) < 14:
            return None, 0
        ethertype = struct.unpack("!H", pkt[12:14])[0]
        off = 14
        while ethertype in (0x8100, 0x88A8) and len(pkt) >= off + 4:
            ethertype = struct.unpack("!H", pkt[off + 2 : off + 4])[0]
            off += 4
        return ethertype, off
    if linktype == DLT_LINUX_SLL:
        if len(pkt) < 16:
            return None, 0
        return struct.unpack("!H", pkt[14:16])[0], 16
    if linktype == DLT_LINUX_SLL2:
        if len(pkt) < 20:
            return None, 0
        return struct.unpack("!H", pkt[0:2])[0], 20
    return None, 0


def _parse_modbus_mbap(payload: bytes) -> List[Dict[str, Any]]:
    """Extract valid Modbus TCP MBAP frames from a TCP payload."""
    frames: List[Dict[str, Any]] = []
    off = 0
    while off + 8 <= len(payload):
        tx_id, proto_id, mbap_len, unit_id, fc = struct.unpack("!HHHBB", payload[off : off + 8])
        if proto_id != 0 or mbap_len < 2 or off + 6 + mbap_len > len(payload):
            break
        frames.append({"tx_id": tx_id, "unit_id": unit_id, "function_code": fc, "length": mbap_len})
        off += 6 + mbap_len
    return frames


def read_pcap_packets(
    path: Path,
    expected_sha256: Optional[str] = None,
    scenario_ips: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """Parse a libpcap file offline and extract link/IP/TCP/Modbus MBAP metadata."""
    if expected_sha256 is not None and not verify_pcap_integrity(path, expected_sha256):
        raise ValueError(f"PCAP SHA-256 mismatch for {path}")

    data = path.read_bytes()
    if len(data) < 24:
        raise ValueError(f"Invalid PCAP file (too short: {len(data)} bytes)")

    magic = data[:4]
    if magic == b"\xd4\xc3\xb2\xa1":
        endian = "<"
    elif magic == b"\xa1\xb2\xc3\xd4":
        endian = ">"
    else:
        raise ValueError(f"Unsupported PCAP magic: {magic.hex()}")

    _, _, _, _, _, _, linktype = struct.unpack(endian + "IHHiIII", data[:24])
    if linktype not in (DLT_EN10MB, DLT_LINUX_SLL, DLT_LINUX_SLL2):
        raise ValueError(f"Unsupported PCAP linktype: {linktype}")

    packets: List[Dict[str, Any]] = []
    ipv4_count = 0
    tcp_count = 0
    scenario_pkt_count = 0
    modbus_frames: List[Dict[str, Any]] = []
    fc_counts: Dict[int, int] = {}

    offset = 24
    while offset + 16 <= len(data):
        ts_sec, ts_usec, incl_len, orig_len = struct.unpack(endian + "IIII", data[offset : offset + 16])
        offset += 16
        if offset + incl_len > len(data):
            break
        pkt = data[offset : offset + incl_len]
        offset += incl_len

        rec: Dict[str, Any] = {"ts": ts_sec + ts_usec / 1_000_000.0, "length": orig_len, "modbus_frames": []}
        ethertype, l3_off = _parse_link_layer(pkt, linktype)
        if ethertype == 0x0800 and len(pkt) >= l3_off + 20:
            ipv4_count += 1
            ihl = (pkt[l3_off] & 0x0F) * 4
            proto = pkt[l3_off + 9]
            src_ip = ".".join(str(b) for b in pkt[l3_off + 12 : l3_off + 16])
            dst_ip = ".".join(str(b) for b in pkt[l3_off + 16 : l3_off + 20])
            rec["src_ip"] = src_ip
            rec["dst_ip"] = dst_ip

            is_scen = scenario_ips is None or (src_ip in scenario_ips and dst_ip in scenario_ips)
            if is_scen:
                scenario_pkt_count += 1

            l4_off = l3_off + ihl
            if proto == 6 and len(pkt) >= l4_off + 20:
                tcp_count += 1
                src_port, dst_port = struct.unpack("!HH", pkt[l4_off : l4_off + 4])
                tcp_hdr_len = ((pkt[l4_off + 12] >> 4) & 0x0F) * 4
                rec["src_port"] = src_port
                rec["dst_port"] = dst_port
                tcp_payload = pkt[l4_off + tcp_hdr_len :]
                if (src_port == 5020 or dst_port == 5020) and tcp_payload:
                    frames = _parse_modbus_mbap(tcp_payload)
                    rec["modbus_frames"] = frames
                    if is_scen:
                        for fr in frames:
                            modbus_frames.append(fr)
                            fc = fr["function_code"]
                            fc_counts[fc] = fc_counts.get(fc, 0) + 1
        packets.append(rec)

    return {
        "file": str(path),
        "linktype": linktype,
        "size_bytes": len(data),
        "sha256": sha256_file(path),
        "packet_count": len(packets),
        "ipv4_count": ipv4_count,
        "tcp_count": tcp_count,
        "scenario_packet_count": scenario_pkt_count,
        "modbus_frame_count": len(modbus_frames),
        "function_codes": fc_counts,
        "packets": packets,
    }
