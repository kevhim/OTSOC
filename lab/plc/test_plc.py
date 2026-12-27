"""Automated tests for the Phase 5 P5.1 simulated Modbus TCP PLC."""

import os
import socket
import subprocess
import sys
import time
import unittest

from pymodbus.client import ModbusTcpClient


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestPLCSimulator(unittest.TestCase):
    def _start_plc(self, port: int, extra_env: dict | None = None) -> subprocess.Popen:
        env = os.environ.copy()
        env["PLC_HOST"] = "127.0.0.1"
        env["PLC_PORT"] = str(port)
        if extra_env:
            env.update(extra_env)
        proc = subprocess.Popen(
            [sys.executable, os.path.join(os.path.dirname(__file__), "plc_server.py")],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    return proc
            except OSError:
                time.sleep(0.05)
        proc.terminate()
        raise RuntimeError(f"PLC failed to start on port {port}")

    def test_initial_values_reads_writes_boundaries_and_reset(self) -> None:
        port = _free_port()
        proc = self._start_plc(port)
        try:
            client = ModbusTcpClient("127.0.0.1", port=port)
            self.assertTrue(client.connect())

            # Initial coils (FC 01)
            co = client.read_coils(0, count=4)
            self.assertFalse(co.isError())
            self.assertEqual(co.bits[:4], [True, True, False, False])

            # Initial discrete inputs (FC 02)
            di = client.read_discrete_inputs(0, count=3)
            self.assertFalse(di.isError())
            self.assertEqual(di.bits[:3], [True, True, False])

            # Initial holding registers (FC 03)
            hr = client.read_holding_registers(0, count=4)
            self.assertFalse(hr.isError())
            self.assertEqual(hr.registers, [1200, 450, 1450, 1])

            # Initial input registers (FC 04)
            ir = client.read_input_registers(0, count=3)
            self.assertFalse(ir.isError())
            self.assertEqual(ir.registers, [1195, 448, 42])

            # Write single coil (FC 05) and holding register (FC 06)
            self.assertFalse(client.write_coil(2, True).isError())
            self.assertFalse(client.write_register(0, 1350).isError())
            self.assertTrue(client.read_coils(2, count=1).bits[0])
            self.assertEqual(client.read_holding_registers(0, count=1).registers[0], 1350)

            # Write multiple registers (FC 16)
            self.assertFalse(client.write_registers(1, [500, 1500]).isError())
            self.assertEqual(client.read_holding_registers(1, count=2).registers, [500, 1500])

            # Boundary handling: address 16 is out of range (0..15)
            oob = client.read_holding_registers(16, count=1)
            self.assertTrue(oob.isError())

            client.close()
        finally:
            proc.terminate()
            proc.wait(timeout=5)

        # Deterministic reset on restart
        proc2 = self._start_plc(port)
        try:
            client2 = ModbusTcpClient("127.0.0.1", port=port)
            self.assertTrue(client2.connect())
            self.assertEqual(client2.read_holding_registers(0, count=4).registers, [1200, 450, 1450, 1])
            self.assertFalse(client2.read_coils(2, count=1).bits[0])
            client2.close()
        finally:
            proc2.terminate()
            proc2.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
