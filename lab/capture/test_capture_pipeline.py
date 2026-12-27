"""Automated tests for P5.4 PCAP readback, SHA-256 verification, and tamper detection."""

import struct
import tempfile
import unittest
from pathlib import Path

from pcap_reader import read_pcap_packets, sha256_file, verify_pcap_integrity


def _write_minimal_pcap(path: Path, payload_count: int = 1) -> None:
    # Global header: little-endian libpcap
    hdr = struct.pack("<IHHiIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 1)
    # Minimal Ethernet(14) + IPv4(20) + TCP(20) with dst_port=5020
    eth = b"\x00" * 12 + b"\x08\x00"
    ip = b"\x45\x00\x00\x28\x00\x01\x00\x00\x40\x06\x00\x00" + bytes([172, 28, 20, 20]) + bytes([172, 28, 20, 10])
    tcp = struct.pack("!HH", 45000, 5020) + b"\x00" * 16
    pkt = eth + ip + tcp
    pkts = b""
    for i in range(payload_count):
        pkts += struct.pack("<IIII", 1700000000 + i, 0, len(pkt), len(pkt)) + pkt
    path.write_bytes(hdr + pkts)


class TestPCAPPipeline(unittest.TestCase):
    def test_readback_sha256_and_tamper_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "sample.pcap"
            _write_minimal_pcap(p, payload_count=2)
            digest = sha256_file(p)
            self.assertTrue(verify_pcap_integrity(p, digest))

            parsed = read_pcap_packets(p, expected_sha256=digest)
            self.assertEqual(parsed["packet_count"], 2)
            self.assertEqual(parsed["modbus_packet_count"], 2)

            # Tamper with file and verify rejection
            p.write_bytes(p.read_bytes() + b"\x00")
            self.assertFalse(verify_pcap_integrity(p, digest))
            with self.assertRaises(ValueError):
                read_pcap_packets(p, expected_sha256=digest)


if __name__ == "__main__":
    unittest.main()
