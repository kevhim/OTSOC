"""Simulated SCADA client for Phase 5 OT lab (S5-N2: SCADA -> PLC telemetry)."""

import logging
import os
import signal
import time
from collections import deque
from pathlib import Path
from typing import Any, Deque, Dict

from pymodbus.client import ModbusTcpClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] scada-sim: %(message)s")
logger = logging.getLogger("scada-sim")
HEALTH_FILE = Path("/tmp/sim_healthy")


def poll_telemetry(host: str, port: int, timeout: float = 2.0) -> Dict[str, Any]:
    """Perform one SCADA telemetry poll (FC 02 discrete, FC 04 input, FC 03 holding)."""
    client = ModbusTcpClient(host, port=port, timeout=timeout)
    if not client.connect():
        raise ConnectionError(f"SCADA failed to connect to PLC {host}:{port}")
    try:
        di = client.read_discrete_inputs(0, count=3)
        if di.isError():
            raise RuntimeError(f"SCADA FC02 read error: {di}")
        ir = client.read_input_registers(0, count=3)
        if ir.isError():
            raise RuntimeError(f"SCADA FC04 read error: {ir}")
        hr = client.read_holding_registers(0, count=4)
        if hr.isError():
            raise RuntimeError(f"SCADA FC03 read error: {hr}")
        return {
            "asset": "scada-sim",
            "plc": f"{host}:{port}",
            "discrete_inputs": list(di.bits[:3]),
            "input_registers": list(ir.registers),
            "holding_registers": list(hr.registers),
        }
    finally:
        client.close()


def main() -> None:
    host = os.getenv("PLC_HOST", "172.28.20.10")
    port = int(os.getenv("PLC_PORT", "5020"))
    interval = float(os.getenv("POLL_INTERVAL", "2.0"))
    max_polls = int(os.getenv("MAX_POLLS", "0"))

    history: Deque[Dict[str, Any]] = deque(maxlen=50)
    running = True

    def _stop(_sig: int, _frame: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    polls = 0
    while running:
        try:
            obs = poll_telemetry(host, port)
            history.append(obs)
            HEALTH_FILE.touch()
            logger.info("SCADA telemetry ok plc=%s ir=%s di=%s", obs["plc"], obs["input_registers"], obs["discrete_inputs"])
        except Exception as exc:
            HEALTH_FILE.unlink(missing_ok=True)
            logger.warning("SCADA telemetry failed (will retry): %s", exc)
        polls += 1
        if max_polls > 0 and polls >= max_polls:
            break
        time.sleep(interval)


if __name__ == "__main__":
    main()
