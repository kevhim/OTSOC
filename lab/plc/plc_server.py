"""Simulated Modbus TCP PLC for Phase 5 isolated OT lab (P5.1).

Simulated OT asset only — never connects to or controls physical equipment.
Register map (0-based addressing, 16 addresses per table: 0..15):
  Coils (FC 01/05/15):
    0: Pump_Run (default 1)
    1: Valve_Open (default 1)
    2: Emergency_Stop (default 0)
    3: Maintenance_Mode (default 0)
    4..15: Reserved (0)
  Discrete Inputs (FC 02):
    0: Pump_Feedback (default 1)
    1: Valve_Limit_Open (default 1)
    2: High_Pressure_Switch (default 0)
    3..15: Reserved (0)
  Holding Registers (FC 03/06/16):
    0: Setpoint_Pressure (default 1200)
    1: Setpoint_Flow (default 450)
    2: Pump_Speed_RPM (default 1450)
    3: Watchdog_Counter (default 1)
    4..15: Reserved (0)
  Input Registers (FC 04):
    0: Process_Pressure (default 1195)
    1: Process_Flow (default 448)
    2: Motor_Temp_C (default 42)
    3..15: Reserved (0)
"""

import asyncio
import logging
import os
import signal
from typing import Dict, List

from pymodbus.datastore import (
    ModbusSequentialDataBlock,
    ModbusServerContext,
    ModbusSlaveContext,
)
from pymodbus.server import ModbusTcpServer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] plc-sim: %(message)s",
)
logger = logging.getLogger("plc-sim")

TABLE_SIZE = 16


def build_initial_values() -> Dict[str, List[int]]:
    """Return deterministic initial register and coil values."""
    coils = [0] * TABLE_SIZE
    coils[0] = int(os.getenv("PLC_INIT_PUMP_RUN", "1"))
    coils[1] = int(os.getenv("PLC_INIT_VALVE_OPEN", "1"))
    coils[2] = int(os.getenv("PLC_INIT_ESTOP", "0"))
    coils[3] = int(os.getenv("PLC_INIT_MAINT_MODE", "0"))

    discrete = [0] * TABLE_SIZE
    discrete[0] = 1
    discrete[1] = 1
    discrete[2] = 0

    holding = [0] * TABLE_SIZE
    holding[0] = int(os.getenv("PLC_INIT_SETPOINT_PRESSURE", "1200"))
    holding[1] = int(os.getenv("PLC_INIT_SETPOINT_FLOW", "450"))
    holding[2] = int(os.getenv("PLC_INIT_PUMP_RPM", "1450"))
    holding[3] = 1

    input_regs = [0] * TABLE_SIZE
    input_regs[0] = int(os.getenv("PLC_INIT_PROCESS_PRESSURE", "1195"))
    input_regs[1] = int(os.getenv("PLC_INIT_PROCESS_FLOW", "448"))
    input_regs[2] = int(os.getenv("PLC_INIT_MOTOR_TEMP_C", "42"))

    return {
        "coils": coils,
        "discrete": discrete,
        "holding": holding,
        "input": input_regs,
    }


def create_plc_context() -> ModbusServerContext:
    """Create a deterministic ModbusServerContext with 16-entry tables."""
    init = build_initial_values()
    store = ModbusSlaveContext(
        di=ModbusSequentialDataBlock(0, init["discrete"]),
        co=ModbusSequentialDataBlock(0, init["coils"]),
        hr=ModbusSequentialDataBlock(0, init["holding"]),
        ir=ModbusSequentialDataBlock(0, init["input"]),
        zero_mode=True,
    )
    return ModbusServerContext(slaves=store, single=True)


async def run_plc_server(host: str, port: int, stop_event: asyncio.Event | None = None) -> None:
    """Start the Modbus TCP server and shut down gracefully when stop_event is set."""
    context = create_plc_context()
    server = ModbusTcpServer(context=context, address=(host, port))
    logger.info("Starting simulated Modbus TCP PLC on %s:%d", host, port)

    if stop_event is None:
        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

    serve_task = asyncio.create_task(server.serve_forever())
    await stop_event.wait()
    logger.info("Shutting down simulated Modbus TCP PLC")
    await server.shutdown()
    serve_task.cancel()
    try:
        await serve_task
    except asyncio.CancelledError:
        pass


def main() -> None:
    host = os.getenv("PLC_HOST", "0.0.0.0")
    port = int(os.getenv("PLC_PORT", "5020"))
    try:
        asyncio.run(run_plc_server(host, port))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
