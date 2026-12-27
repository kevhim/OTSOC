"""Simulated HMI client for Phase 5 OT lab (S5-N1: HMI -> PLC polling)."""

import logging
import os
import signal
import time
from pathlib import Path
from typing import Any, Dict

from pymodbus.client import ModbusTcpClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] hmi-sim: %(message)s")
logger = logging.getLogger("hmi-sim")
HEALTH_FILE = Path("/tmp/sim_healthy")


def poll_once(host: str, port: int, timeout: float = 2.0) -> Dict[str, Any]:
    """Perform one read-only HMI poll (FC 01 coils + FC 03 holding registers)."""
    client = ModbusTcpClient(host, port=port, timeout=timeout)
    if not client.connect():
        raise ConnectionError(f"HMI failed to connect to PLC {host}:{port}")
    try:
        co = client.read_coils(0, count=4)
        if co.isError():
            raise RuntimeError(f"HMI FC01 read error: {co}")
        hr = client.read_holding_registers(0, count=4)
        if hr.isError():
            raise RuntimeError(f"HMI FC03 read error: {hr}")
        return {
            "asset": "hmi-sim",
            "plc": f"{host}:{port}",
            "coils": list(co.bits[:4]),
            "holding_registers": list(hr.registers),
        }
    finally:
        client.close()


def main() -> None:
    host = os.getenv("PLC_HOST", "172.28.20.10")
    port = int(os.getenv("PLC_PORT", "5020"))
    interval = float(os.getenv("POLL_INTERVAL", "2.0"))
    max_polls = int(os.getenv("MAX_POLLS", "0"))

    running = True

    def _stop(_sig: int, _frame: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    polls = 0
    while running:
        try:
            obs = poll_once(host, port)
            HEALTH_FILE.touch()
            logger.info("HMI poll ok plc=%s coils=%s hr=%s", obs["plc"], obs["coils"], obs["holding_registers"])
        except Exception as exc:
            HEALTH_FILE.unlink(missing_ok=True)
            logger.warning("HMI poll failed (will retry): %s", exc)
        polls += 1
        if max_polls > 0 and polls >= max_polls:
            break
        time.sleep(interval)


if __name__ == "__main__":
    main()
