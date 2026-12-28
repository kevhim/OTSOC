"""Automated tests for P5.4 PCAP link-layer parsing, Modbus MBAP framing, and tamper detection."""

import struct
import tempfile
import unittest
from pathlib import Path

from pcap_reader import (
    DLT_EN10MB,
    DLT_LINUX_SLL,
    DLT_LINUX_SLL2,
    read_pcap_packets,
    sha256_file,
    verify_pcap_integrity,
)


def _build_ipv4_tcp_modbus(src_ip: bytes, dst_ip: bytes, fc: int = 3) -> bytes:
    mbap = struct.pack("!HHHBB", 1, 0, 6, 1, fc) + b"\x00\x00\x00\x04"
    tcp = struct.pack("!HHIIHHHH", 45000, 5020, 1, 1, 5 << 12, 65535, 0, 0) + mbap
    total_len = 20 + len(tcp)
    ip = struct.pack("!BBHHHBBH", 0x45, 0, total_len, 1, 0, 64, 6, 0) + src_ip + dst_ip
    return ip + tcp


def _write_pcap(path: Path, linktype: int, link_hdr: bytes, l3_payload: bytes) -> None:
    ghdr = struct.pack("<IHHiIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, linktype)
    pkt = link_hdr + l3_payload
    phdr = struct.pack("<IIII", 1700000000, 0, len(pkt), len(pkt))
    path.write_bytes(ghdr + phdr + pkt)


class TestPCAPPipeline(unittest.TestCase):
    def test_en10mb_sll_sll2_and_modbus_mbap(self) -> None:
        l3 = _build_ipv4_tcp_modbus(bytes([172, 28, 20, 20]), bytes([172, 28, 20, 10]), fc=3)
        with tempfile.TemporaryDirectory() as td:
            for name, lt, lhdr in [
                ("eth.pcap", DLT_EN10MB, b"\x00" * 12 + b"\x08\x00"),
                ("sll.pcap", DLT_LINUX_SLL, b"\x00" * 14 + b"\x08\x00"),
                ("sll2.pcap", DLT_LINUX_SLL2, b"\x08\x00" + b"\x00" * 18),
            ]:
                p = Path(td) / name
                _write_pcap(p, lt, lhdr, l3)
                parsed = read_pcap_packets(p, scenario_ips={"172.28.20.20", "172.28.20.10"})
                self.assertEqual(parsed["linktype"], lt)
                self.assertEqual(parsed["packet_count"], 1)
                self.assertEqual(parsed["scenario_packet_count"], 1)
                self.assertEqual(parsed["modbus_frame_count"], 1)
                self.assertEqual(parsed["function_codes"], {3: 1})

    def test_sha256_tamper_and_invalid_pcap(self) -> None:
        l3 = _build_ipv4_tcp_modbus(bytes([172, 28, 20, 20]), bytes([172, 28, 20, 10]), fc=6)
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "valid.pcap"
            _write_pcap(p, DLT_LINUX_SLL, b"\x00" * 14 + b"\x08\x00", l3)
            digest = sha256_file(p)
            self.assertTrue(verify_pcap_integrity(p, digest))

            # Tamper
            p.write_bytes(p.read_bytes() + b"\x00")
            self.assertFalse(verify_pcap_integrity(p, digest))
            with self.assertRaises(ValueError):
                read_pcap_packets(p, expected_sha256=digest)

            # Invalid magic
            bad = Path(td) / "bad.pcap"
            bad.write_bytes(b"NOT_A_PCAP_FILE_AT_ALL_123456")
            with self.assertRaises(ValueError):
                read_pcap_packets(bad)


if __name__ == "__main__":
    unittest.main()
