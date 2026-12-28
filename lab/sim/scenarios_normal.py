"""Reproducible normal OT scenario runner (S5-N1, S5-N2, S5-N3) for Phase 5 P5.2."""

import json
import os
import sys
from typing import Any, Dict

from ews_client import run_planned_maintenance
from hmi_client import poll_once
from scada_client import poll_telemetry


def run_s5_n1(host: str, port: int, polls: int = 3) -> Dict[str, Any]:
    """S5-N1: HMI -> PLC periodic Modbus FC 01/03 reads."""
    results = [poll_once(host, port) for _ in range(polls)]
    return {"scenario": "S5-N1", "status": "PASS", "polls": len(results), "last": results[-1]}


def run_s5_n2(host: str, port: int, polls: int = 3) -> Dict[str, Any]:
    """S5-N2: SCADA -> PLC scheduled supervisory reads (FC 02/03/04)."""
    results = [poll_telemetry(host, port) for _ in range(polls)]
    return {"scenario": "S5-N2", "status": "PASS", "polls": len(results), "last": results[-1]}


def run_s5_n3(host: str, port: int) -> Dict[str, Any]:
    """S5-N3: Approved EWS -> PLC authorized maintenance window access."""
    res = run_planned_maintenance(host, port, new_setpoint_pressure=1250, maintenance_window_active=True)
    assert res["after_hr"][0] == 1250
    return {"scenario": "S5-N3", "status": "PASS", "result": res}


def main() -> int:
    scenario = sys.argv[1] if len(sys.argv) > 1 else "all"
    sup_host = os.getenv("PLC_SUPERVISORY_HOST", "172.28.20.10")
    ctrl_host = os.getenv("PLC_CONTROL_HOST", "172.28.10.10")
    port = int(os.getenv("PLC_PORT", "5020"))

    out = []
    if scenario in ("S5-N1", "all"):
        out.append(run_s5_n1(sup_host, port))
    if scenario in ("S5-N2", "all"):
        out.append(run_s5_n2(sup_host, port))
    if scenario in ("S5-N3", "all"):
        out.append(run_s5_n3(ctrl_host, port))

    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
