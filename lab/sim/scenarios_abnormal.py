"""Controlled abnormal OT scenario runner (S5-A1..S5-A5) for Phase 5 P5.3."""

import argparse
import json
import os
import socket
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

from ews_client import run_planned_maintenance
from pymodbus.client import ModbusTcpClient

SIMULATOR_VERSION = "pymodbus-3.7.4-p5.3"
ALLOWED_PLC_HOSTS = {"172.28.10.10", "172.28.20.10", "127.0.0.1"}
BASELINE_COILS = [True, True, False, False]
BASELINE_HR = [1200, 450, 1450, 1]

SCENARIO_DEFINITIONS: Dict[str, Dict[str, Any]] = {
    "S5-A1": {
        "name": "First-seen peer",
        "assets": ["unregistered-peer", "plc-sim"],
        "expected_behavior": "Unregistered peer initiates Modbus FC 03 read session to plc-sim",
    },
    "S5-A2": {
        "name": "Unexpected Modbus write",
        "assets": ["hmi-sim", "plc-sim"],
        "expected_behavior": "HMI performs unexpected FC 05/06 write to plc-sim",
    },
    "S5-A3": {
        "name": "Write burst",
        "assets": ["hmi-sim", "plc-sim"],
        "expected_behavior": "Bounded high-frequency FC 06 write burst (10 writes) to plc-sim",
    },
    "S5-A4": {
        "name": "Out-of-window EWS access",
        "assets": ["ews-sim", "plc-sim"],
        "expected_behavior": "EWS access outside approved maintenance window is flagged/refused",
    },
    "S5-A5": {
        "name": "Unauthorized zone flow",
        "assets": ["hmi-sim", "plc-sim"],
        "expected_behavior": "Cross-zone connection from ot_supervisory_net to ot_control_net is blocked",
    },
}


def validate_target_host(host: str) -> None:
    if host not in ALLOWED_PLC_HOSTS:
        raise ValueError(f"Target host {host!r} is outside configured lab allowlist {sorted(ALLOWED_PLC_HOSTS)}")


def read_plc_state(host: str, port: int, timeout: float = 2.0) -> Dict[str, Any]:
    validate_target_host(host)
    client = ModbusTcpClient(host, port=port, timeout=timeout)
    if not client.connect():
        raise ConnectionError(f"Failed to connect to PLC {host}:{port}")
    try:
        co = client.read_coils(0, count=4)
        hr = client.read_holding_registers(0, count=4)
        if co.isError() or hr.isError():
            raise RuntimeError(f"PLC state read error: co={co} hr={hr}")
        return {"coils": list(co.bits[:4]), "holding_registers": list(hr.registers)}
    finally:
        client.close()


def reset_plc_baseline(host: str, port: int, timeout: float = 2.0) -> bool:
    """Restore deterministic PLC baseline coils and holding registers."""
    validate_target_host(host)
    client = ModbusTcpClient(host, port=port, timeout=timeout)
    if not client.connect():
        raise ConnectionError(f"Failed to connect to PLC {host}:{port} for reset")
    try:
        for idx, val in enumerate(BASELINE_COILS):
            if client.write_coil(idx, val).isError():
                return False
        if client.write_registers(0, BASELINE_HR).isError():
            return False
    finally:
        client.close()
    state = read_plc_state(host, port, timeout=timeout)
    return state["coils"] == BASELINE_COILS and state["holding_registers"] == BASELINE_HR


def run_scenario(
    scenario_id: str,
    sup_host: str = "172.28.20.10",
    ctrl_host: str = "172.28.10.10",
    port: int = 5020,
    execution_id: str | None = None,
    simulate_zone_block: bool = False,
) -> Dict[str, Any]:
    if scenario_id not in SCENARIO_DEFINITIONS:
        raise ValueError(f"Unsupported scenario ID: {scenario_id!r}")

    validate_target_host(sup_host)
    validate_target_host(ctrl_host)

    exec_id = execution_id or str(uuid.uuid4())
    started_at = datetime.now(timezone.utc).isoformat()
    defn = SCENARIO_DEFINITIONS[scenario_id]

    target_host = ctrl_host if scenario_id == "S5-A4" else sup_host
    state_before = read_plc_state(target_host, port)
    observed: Dict[str, Any] = {}
    assertions: Dict[str, bool] = {}
    error_msg: str | None = None

    try:
        if scenario_id == "S5-A1":
            client = ModbusTcpClient(sup_host, port=port, timeout=2.0)
            assert client.connect()
            try:
                hr = client.read_holding_registers(0, count=4)
                observed = {"peer": "unregistered-peer", "fc": 3, "registers": list(hr.registers)}
                assertions["unregistered_read_succeeded"] = not hr.isError()
            finally:
                client.close()

        elif scenario_id == "S5-A2":
            client = ModbusTcpClient(sup_host, port=port, timeout=2.0)
            assert client.connect()
            try:
                w_hr = client.write_register(0, 1300)
                w_co = client.write_coil(2, True)
                after = client.read_holding_registers(0, count=1)
                observed = {"fc": [5, 6], "written_hr0": 1300, "read_back_hr0": after.registers[0]}
                assertions["unexpected_write_applied"] = (not w_hr.isError()) and (not w_co.isError()) and (after.registers[0] == 1300)
            finally:
                client.close()

        elif scenario_id == "S5-A3":
            client = ModbusTcpClient(sup_host, port=port, timeout=2.0)
            assert client.connect()
            try:
                writes = 10
                ok_count = 0
                for i in range(writes):
                    res = client.write_register(0, 1200 + i)
                    if not res.isError():
                        ok_count += 1
                observed = {"fc": 6, "burst_count": writes, "succeeded": ok_count}
                assertions["burst_completed"] = ok_count == writes
            finally:
                client.close()

        elif scenario_id == "S5-A4":
            maint_window = os.getenv("MAINT_WINDOW_ACTIVE", "false").lower() == "true"
            refused = False
            try:
                run_planned_maintenance(ctrl_host, port, new_setpoint_pressure=1300, maintenance_window_active=maint_window)
            except PermissionError:
                refused = True
            observed = {"asset": "ews-sim", "maint_window_active": maint_window, "action": "refused_out_of_window", "refused_by_policy": refused}
            assertions["out_of_window_refused"] = refused

        elif scenario_id == "S5-A5":
            if simulate_zone_block:
                res = 113  # EHOSTUNREACH simulated for unit test without Docker bridge
            else:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(1.5)
                res = sock.connect_ex((ctrl_host, port))
                sock.close()
            observed = {"source": "hmi-sim", "target": f"{ctrl_host}:{port}", "connect_ex": res}
            assertions["cross_zone_blocked"] = res != 0

    except Exception as exc:
        error_msg = str(exc)

    reset_ok = reset_plc_baseline(target_host, port)
    state_after = read_plc_state(target_host, port)
    assertions["reset_restored_baseline"] = reset_ok

    passed = (error_msg is None) and all(assertions.values())
    return {
        "scenario_id": scenario_id,
        "execution_id": exec_id,
        "status": "PASS" if passed else "FAIL",
        "started_at": started_at,
        "ended_at": datetime.now(timezone.utc).isoformat(),
        "simulator_version": SIMULATOR_VERSION,
        "participating_assets": defn["assets"],
        "expected_behavior": defn["expected_behavior"],
        "observed_behavior": observed,
        "plc_state_before": state_before,
        "plc_state_after": state_after,
        "assertions": assertions,
        "reset_verified": reset_ok,
        "pcap_artifact": None,
        "error": error_msg,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Phase 5 P5.3 Abnormal OT Scenario Runner")
    parser.add_argument("--scenario", default="all", help="Scenario ID (S5-A1..S5-A5 or all)")
    parser.add_argument("--list", action="store_true", help="List supported scenario IDs")
    parser.add_argument("--execution-id", default=None, help="Optional execution ID")
    parser.add_argument("--output-dir", default=None, help="Optional directory to write JSON reports")
    args = parser.parse_args()

    if args.list:
        print(json.dumps(sorted(SCENARIO_DEFINITIONS.keys())))
        return 0

    sup_host = os.getenv("PLC_SUPERVISORY_HOST", "172.28.20.10")
    ctrl_host = os.getenv("PLC_CONTROL_HOST", "172.28.10.10")
    port = int(os.getenv("PLC_PORT", "5020"))

    targets: List[str] = sorted(SCENARIO_DEFINITIONS.keys()) if args.scenario == "all" else [args.scenario]
    results = []
    all_ok = True
    for sid in targets:
        res = run_scenario(sid, sup_host=sup_host, ctrl_host=ctrl_host, port=port, execution_id=args.execution_id)
        results.append(res)
        if res["status"] != "PASS":
            all_ok = False
        if args.output_dir:
            out_dir = Path(args.output_dir)
            out_dir.mkdir(parents=True, exist_ok=True)
            (out_dir / f"{sid}_{res['execution_id']}.json").write_text(json.dumps(res, indent=2))

    print(json.dumps(results, indent=2))
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
