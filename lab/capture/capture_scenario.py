"""Host-side PCAP capture & evidence orchestrator for Phase 5 P5.4."""

import argparse
import json
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

from pcap_reader import read_pcap_packets

ALL_SCENARIOS = ["S5-N1", "S5-N2", "S5-N3", "S5-A1", "S5-A2", "S5-A3", "S5-A4", "S5-A5"]
ARTIFACTS_ROOT = Path(__file__).resolve().parent.parent / "artifacts"


def run_capture_for_scenario(scenario_id: str, execution_id: str) -> Dict[str, Any]:
    pcap_dir = ARTIFACTS_ROOT / "pcap" / execution_id
    manifest_dir = ARTIFACTS_ROOT / "manifests" / execution_id
    pcap_dir.mkdir(parents=True, exist_ok=True)
    manifest_dir.mkdir(parents=True, exist_ok=True)

    pcap_file = pcap_dir / f"{scenario_id}.pcap"
    cap_name = f"otsoc_cap_{execution_id}_{scenario_id.lower()}"
    started_at = datetime.now(timezone.utc).isoformat()

    # Start bounded tcpdump attached to plc-sim network namespace (NET_RAW only, no NET_ADMIN, no host ports)
    cap_cmd = [
        "docker", "run", "-d", "--name", cap_name,
        "--network", "container:otsoc_lab_plc_sim",
        "--cap-add", "NET_RAW",
        "-v", f"{pcap_dir.resolve()}:/capture",
        "lab-capture",
        "tcpdump", "--immediate-mode", "-i", "any", "-nn", "-U", "-w", f"/capture/{scenario_id}.pcap", "tcp port 5020",
    ]
    subprocess.run(cap_cmd, check=True, stdout=subprocess.DEVNULL)
    time.sleep(1.0)

    try:
        if scenario_id.startswith("S5-N"):
            if scenario_id == "S5-N3":
                container = "otsoc_lab_ews_sim"
            elif scenario_id == "S5-N2":
                container = "otsoc_lab_scada_sim"
            else:
                container = "otsoc_lab_hmi_sim"
            scen_cmd = ["docker", "exec", container, "python3", "scenarios_normal.py", scenario_id]
        else:
            container = "otsoc_lab_ews_sim" if scenario_id == "S5-A4" else "otsoc_lab_hmi_sim"
            scen_cmd = ["docker", "exec", container, "python3", "scenarios_abnormal.py", "--scenario", scenario_id, "--execution-id", execution_id]
        proc = subprocess.run(scen_cmd, capture_output=True, text=True, check=True, timeout=30)
        scen_out = json.loads(proc.stdout)
    finally:
        subprocess.run(["docker", "stop", "-t", "5", cap_name], capture_output=True)
        subprocess.run(["docker", "wait", cap_name], capture_output=True)
        subprocess.run(["docker", "rm", "-f", cap_name], capture_output=True)

    parsed = read_pcap_packets(pcap_file)
    manifest = {
        "execution_id": execution_id,
        "scenario_id": scenario_id,
        "classification": "normal" if scenario_id.startswith("S5-N") else "abnormal",
        "started_at": started_at,
        "ended_at": datetime.now(timezone.utc).isoformat(),
        "capture_tool": "tcpdump/libpcap",
        "pcap_filename": pcap_file.name,
        "pcap_size_bytes": parsed["size_bytes"],
        "sha256": parsed["sha256"],
        "packet_count": parsed["packet_count"],
        "modbus_frame_count": parsed["modbus_frame_count"],
        "scenario_result": scen_out,
    }
    (manifest_dir / f"{scenario_id}.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description="Phase 5 P5.4 PCAP Capture Orchestrator")
    parser.add_argument("--scenario", default="all", help="Scenario ID or 'all'")
    parser.add_argument("--execution-id", default=None, help="Execution ID")
    args = parser.parse_args()

    exec_id = args.execution_id or f"exec-{uuid.uuid4().hex[:8]}"
    targets: List[str] = ALL_SCENARIOS if args.scenario == "all" else [args.scenario]
    results = [run_capture_for_scenario(sid, exec_id) for sid in targets]
    print(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
