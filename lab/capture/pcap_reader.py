"""Offline PCAP reader, SHA-256 verifier, and Modbus TCP metadata parser (P5.4)."""

import hashlib
import struct
from pathlib import Path
from typing import Any, Dict, List


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_pcap_integrity(path: Path, expected_sha256: str) -> bool:
    return sha256_file(path) == expected_sha256


def read_pcap_packets(path: Path, expected_sha256: str | None = None) -> Dict[str, Any]:
    """Parse a libpcap file offline and extract Ethernet/IPv4/TCP/Modbus metadata."""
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

    packets: List[Dict[str, Any]] = []
    offset = 24
    while offset + 16 <= len(data):
        ts_sec, ts_usec, incl_len, orig_len = struct.unpack(endian + "IIII", data[offset : offset + 16])
        offset += 16
        pkt = data[offset : offset + incl_len]
        offset += incl_len

        rec: Dict[str, Any] = {
            "ts": ts_sec + ts_usec / 1_000_000.0,
            "length": orig_len,
            "modbus_tcp": False,
        }
        # Ethernet (14) + IPv4 (20+) + TCP (20+)
        if len(pkt) >= 54 and pkt[12:14] == b"\x08\x00":
            ihl = (pkt[14] & 0x0F) * 4
            proto = pkt[23]
            src_ip = ".".join(str(b) for b in pkt[26:30])
            dst_ip = ".".join(str(b) for b in pkt[30:34])
            rec["src_ip"] = src_ip
            rec["dst_ip"] = dst_ip
            if proto == 6 and len(pkt) >= 14 + ihl + 20:
                tcp_off = 14 + ihl
                src_port, dst_port = struct.unpack("!HH", pkt[tcp_off : tcp_off + 4])
                rec["src_port"] = src_port
                rec["dst_port"] = dst_port
                if src_port == 5020 or dst_port == 5020:
                    rec["modbus_tcp"] = True
        packets.append(rec)

    return {
        "file": str(path),
        "size_bytes": len(data),
        "sha256": sha256_file(path),
        "packet_count": len(packets),
        "modbus_packet_count": sum(1 for p in packets if p["modbus_tcp"]),
        "packets": packets,
    }
