# Phase 5 — OT Lab Architecture and Implementation Plan

- **Status**: **PHASE 5 PLANNING ONLY / NOT STARTED**
- **Dependency**: Phase 5 implementation must not begin until remote CI (Run #86) is accepted and Phase 4 is formally closed.

---

## 1. Executive Scope & Objective
Build an isolated, repeatable, open-source OT simulation environment (`lab/`) to repeatedly generate **normal** and **controlled abnormal** Modbus/OT traffic without touching any production control network.

**Exit Criterion**: Normal and controlled abnormal OT traffic can be generated repeatedly across clean-reset runs.

**Non-Goals**: Phase 5 does **not** implement the Phase 6 passive OT sensor (Suricata/Zeek), Phase 7 OT context engine, or Phase 8 correlation/risk engine.

---

## 2. Proposed Architecture & Network Topology
- **Orchestration**: Docker Compose (`lab/docker-compose.yml`) with deterministic clean-reset scripts and versioned scenario manifests.
- **Simulated OT Assets**:
  - **PLC Simulator**: OpenPLC (or `pymodbus` server for lightweight deterministic register/coil state).
  - **Simulated HMI / SCADA / Engineering Workstation**: Containerized Python (`pymodbus`) clients with distinct static lab IPs.
- **Traffic Generation & Capture**:
  - Normal & abnormal Modbus TCP scripts, `tcpreplay` for PCAP replay, `tcpdump`/`tshark` for PCAP capture + SHA-256 artifact checksums.
- **Network Isolation**:
  - Separate internal Docker bridge networks (`ot_control_net`, `ot_supervisory_net`, `ot_mgmt_net`) with `internal: true` (no external/production routing or bridging).

---

## 3. Scenario Catalogue (Versioned Oracles)

| ID | Category | Scenario | Expected Behavior / Oracle |
|---|---|---|---|
| `S5-N1` | Normal | HMI -> PLC polling | Periodic Modbus FC 03/01 reads |
| `S5-N2` | Normal | SCADA -> PLC telemetry | Scheduled supervisory reads |
| `S5-N3` | Normal | Approved EWS -> PLC | Authorized maintenance window access |
| `S5-A1` | Abnormal | First-seen peer | Unregistered IP initiates Modbus session |
| `S5-A2` | Abnormal | Unexpected Modbus write | FC 05/06/15/16 write from HMI/unapproved peer |
| `S5-A3` | Abnormal | Write burst | High-frequency Modbus write burst |
| `S5-A4` | Abnormal | Out-of-window EWS access | EWS access outside approved maintenance window |
| `S5-A5` | Abnormal | Unauthorized zone flow | Cross-zone traffic violating allowed paths |

---

## 4. Repeatability, Safety & Isolation Controls
- **Repeatability**: Clean reset before every run; 3 successive runs per scenario compared by normalized flow/function-code counts and PCAP SHA-256 manifests (ignoring wall-clock timestamps).
- **Safety**: Zero physical PLC/SIS connections, zero production IP routing/bridging, zero active probing of real industrial assets, machine-verifiable `internal: true` network isolation checks.

---

## 5. Milestones & Acceptance Criteria
- **P5.0**: Architecture and safety approval.
- **P5.1**: Isolated laboratory infrastructure (`lab/docker-compose.yml`, internal networks).
- **P5.2**: Normal (`S5-N1`..`S5-N3`) and controlled abnormal (`S5-A1`..`S5-A5`) traffic generators.
- **P5.3**: Scenario manifest schema & clean-reset harness.
- **P5.4**: PCAP capture/replay and artifact checksum management.
- **P5.5**: 3-run repeatability and network-isolation qualification.
- **P5.6**: Final Phase 5 exit review.
