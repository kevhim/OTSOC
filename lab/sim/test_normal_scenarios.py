"""Automated tests for P5.2 HMI, SCADA, EWS, and S5-N1..S5-N3 repeatability."""

import os
import socket
import subprocess
import sys
import time
import unittest

from ews_client import run_planned_maintenance
from hmi_client import poll_once
from scada_client import poll_telemetry
from scenarios_normal import run_s5_n1, run_s5_n2, run_s5_n3


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestNormalOTScenarios(unittest.TestCase):
    def _start_plc(self, port: int) -> subprocess.Popen:
        env = os.environ.copy()
        env["PLC_HOST"] = "127.0.0.1"
        env["PLC_PORT"] = str(port)
        plc_path = os.path.join(os.path.dirname(__file__), "..", "plc", "plc_server.py")
        if not os.path.exists(plc_path):
            plc_path = "/plc/plc_server.py"
        proc = subprocess.Popen([sys.executable, plc_path], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    return proc
            except OSError:
                time.sleep(0.05)
        proc.terminate()
        raise RuntimeError(f"PLC failed to start on {port}")

    def test_hmi_scada_ews_and_repeatability(self) -> None:
        port = _free_port()

        # Unavailable PLC handling
        with self.assertRaises(ConnectionError):
            poll_once("127.0.0.1", port, timeout=0.3)

        # Planned maintenance refused outside window
        with self.assertRaises(PermissionError):
            run_planned_maintenance("127.0.0.1", port, maintenance_window_active=False)

        # Run 1
        proc1 = self._start_plc(port)
        try:
            r1_n1 = run_s5_n1("127.0.0.1", port, polls=2)
            r1_n2 = run_s5_n2("127.0.0.1", port, polls=2)
            r1_n3 = run_s5_n3("127.0.0.1", port)
        finally:
            proc1.terminate()
            proc1.wait(timeout=5)

        # Run 2 (clean reset)
        proc2 = self._start_plc(port)
        try:
            r2_n1 = run_s5_n1("127.0.0.1", port, polls=2)
            r2_n2 = run_s5_n2("127.0.0.1", port, polls=2)
            r2_n3 = run_s5_n3("127.0.0.1", port)
        finally:
            proc2.terminate()
            proc2.wait(timeout=5)

        self.assertEqual(r1_n1, r2_n1)
        self.assertEqual(r1_n2, r2_n2)
        self.assertEqual(r1_n3, r2_n3)
        self.assertEqual(r1_n3["result"]["after_hr"][0], 1250)


if __name__ == "__main__":
    unittest.main()
