"""Simulated Engineering Workstation (EWS) for Phase 5 OT lab (S5-N3)."""

import logging
import os
import signal
import time
from pathlib import Path
from typing import Any, Dict

from pymodbus.client import ModbusTcpClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] ews-sim: %(message)s")
logger = logging.getLogger("ews-sim")
HEALTH_FILE = Path("/tmp/sim_healthy")


def run_planned_maintenance(
    host: str,
    port: int,
    new_setpoint_pressure: int = 1250,
    maintenance_window_active: bool = True,
    timeout: float = 2.0,
) -> Dict[str, Any]:
    """Execute an approved EWS maintenance operation on the simulated PLC."""
    if not maintenance_window_active:
        raise PermissionError("EWS maintenance refused: maintenance_window_active=False")

    client = ModbusTcpClient(host, port=port, timeout=timeout)
    if not client.connect():
        raise ConnectionError(f"EWS failed to connect to PLC {host}:{port}")
    try:
        before = client.read_holding_registers(0, count=4)
        if before.isError():
            raise RuntimeError(f"EWS pre-read error: {before}")

        # Enter maintenance mode (coil 3 = True), update setpoint (HR 0), then exit maintenance mode
        if client.write_coil(3, True).isError():
            raise RuntimeError("EWS failed to set Maintenance_Mode coil")
        if client.write_register(0, new_setpoint_pressure).isError():
            raise RuntimeError("EWS failed to write Setpoint_Pressure")
        if client.write_coil(3, False).isError():
            raise RuntimeError("EWS failed to clear Maintenance_Mode coil")

        after = client.read_holding_registers(0, count=4)
        if after.isError():
            raise RuntimeError(f"EWS post-read error: {after}")

        return {
            "asset": "ews-sim",
            "plc": f"{host}:{port}",
            "operation": "planned_maintenance",
            "before_hr": list(before.registers),
            "after_hr": list(after.registers),
        }
    finally:
        client.close()


def main() -> None:
    HEALTH_FILE.touch()
    running = True

    def _stop(_sig: int, _frame: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    logger.info("EWS simulator standby on ot_control_net / ot_mgmt_net")
    while running:
        time.sleep(2.0)


if __name__ == "__main__":
    main()
