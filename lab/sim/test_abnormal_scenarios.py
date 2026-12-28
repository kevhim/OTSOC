"""Automated tests for Phase 5 P5.3 abnormal OT scenarios (S5-A1..S5-A5)."""

import os
import socket
import subprocess
import sys
import time
import unittest

from scenarios_abnormal import (
    BASELINE_COILS,
    BASELINE_HR,
    read_plc_state,
    reset_plc_baseline,
    run_scenario,
    validate_target_host,
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestAbnormalOTScenarios(unittest.TestCase):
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

    def test_validation_and_allowlist(self) -> None:
        with self.assertRaises(ValueError):
            validate_target_host("8.8.8.8")
        with self.assertRaises(ValueError):
            run_scenario("S5-INVALID", sup_host="127.0.0.1", ctrl_host="127.0.0.1")

    def test_all_abnormal_scenarios_reset_and_repeatability(self) -> None:
        port = _free_port()
        proc = self._start_plc(port)
        try:
            for run_idx in range(2):
                for sid in ("S5-A1", "S5-A2", "S5-A3", "S5-A4", "S5-A5"):
                    res = run_scenario(
                        sid,
                        sup_host="127.0.0.1",
                        ctrl_host="127.0.0.1",
                        port=port,
                        execution_id=f"run-{run_idx}-{sid}",
                        simulate_zone_block=(sid == "S5-A5"),
                    )
                    self.assertEqual(res["status"], "PASS", f"{sid} failed: {res}")
                    self.assertTrue(res["reset_verified"])
                    self.assertEqual(res["plc_state_after"]["coils"], BASELINE_COILS)
                    self.assertEqual(res["plc_state_after"]["holding_registers"], BASELINE_HR)

            # Explicit reset verification
            self.assertTrue(reset_plc_baseline("127.0.0.1", port))
            state = read_plc_state("127.0.0.1", port)
            self.assertEqual(state["holding_registers"], BASELINE_HR)
        finally:
            proc.terminate()
            proc.wait(timeout=5)


if __name__ == "__main__":
    unittest.main()
