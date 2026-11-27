# RedCyberFox OT-SOC — Standalone Pitch Demo Dashboard

This standalone frontend folder showcases the **RedCyberFox OT-SOC** web UI for summit pitches and live demonstrations without modifying or requiring the Phase 1/Phase 4 core backend or `dashboard/` directory.

## Key Capabilities Demonstrated
- **No Backend Required by Default**: Opens directly in **Demo Simulation Mode** (clearly labeled in the UI banner), with an optional switch to **Live API** polling (`tenant_query.ts`).
- **Real-Time Clock-Anchored Timestamps**: Every session launch, reset, telemetry tick, and simulated incident anchors all timestamps dynamically to `Date.now()`, ensuring accurate local date and wall-clock times whenever it runs.
- **Rural & Legacy Hardware Focus**: Multi-site presets (`rural-substation-01`, `water-plant-west`, `test-tenant`) highlighting constrained `2 vCPU / 2–4 GB RAM` HMIs, passive OT RTU/PLC taps, and explicit visibility blind spots (Architecture Rule #12).
- **Interactive Pitch Scenarios**:
  - **Trigger USB → YARA-X → PLC Attack**: Runs a 4-stage kill chain with explainable Risk Score factors and an **R3 Human Approval Gate**.
  - **Simulate WAN Outage / Restore WAN & Sync**: Demonstrates SQLite WAL offline buffering (`BUFFERED_OFFLINE`) and zero-gap sequence reconciliation upon reconnect.
  - **Resource Governor Mode**: Cycles `NORMAL` → `RESOURCE-SAVER` → `EMERGENCY`.

## Running Locally

```bash
cd demo-dashboard
npm ci
npm run dev
```

Open `http://localhost:5173/` in your browser.

## Verification

```bash
npm run lint
npm test
npm run build
```
