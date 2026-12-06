# Haiwell HMI for Festo MPS

Human Machine Interface (HMI) project for a 3-station **Festo Modular Production System (MPS)** (*Distributing*, *Testing*, and *Processing*) built in **Haiwell Cloud SCADA Develop (`3.50.1.19`)** for a **Haiwell B7H** (`1024x600`) touch panel.

---

## Communication & Hardware Architecture

- **HMI Target:** Haiwell HMI `B7H` (`a40i`, `1024x600`)
- **Serial Bus:** RS-485 daisy-chain on `COM2` (`9600-8-N-1`, Modbus RTU Master)
- **PLC Slaves:**
  - `Modbus_1` — Mitsubishi `FX3U-32MT` (Station 1: Distributing, Slave ID `1`)
  - `Modbus_2` — Mitsubishi `FX3U-32MT` (Station 2: Testing, Slave ID `2`)
  - `Modbus_3D` — Delta `DVP-32ES200T` (Station 3: Processing, Slave ID `3`)
- **`COM2` Anti-Reset Polling & Cache Settings:**
  - `Timeout = 500 ms`, `InitErrorCount = 5`, `TryCommCount = 3`, `TryIntervalSecond = 1000 ms`, `IntervalOfComm = 20 ms`, `Interval_H = 100 ms`, `Interval = 300 ms`, `Interval_L = 1000 ms`, `BlockLength = 48`, `WinCache = 1`, `AlwaysCache = 1` on windows `1..5`.

---

## Repository Structure

```text
.
├── Project1.hwdev                  # Complete Haiwell Cloud SCADA Develop (3.50.1.19) project
├── scripts/                        # Extracted Haiwell JS runtime tasks from Project1.hwdev
│   ├── task_17_line_ctrl_alarms.js # APP_START script: line control, stuck-coil guard, 12-alarm engine & local SQLite history
│   └── task_*.js                   # UI popup & control action scripts
├── docs/                           # Exported configuration & Modbus RTU address tables
│   ├── devices_modbus_rtu.csv      # RS-485 COM2 communication parameters (Modbus_1/2/3D)
│   ├── variables.csv               # 170 PLC & internal HMI tags with Modbus addresses
│   ├── windows.csv                 # HMI window list (Win 1..5, AlwaysCache=1)
│   └── project_properties.txt      # Project configuration summary
└── legacy_bigquery_logger/         # Archived 6-page cycle logger scripts (cloud URL & API key redacted)
    ├── hmi-station-captures.js     # Station sequence capture handlers
    └── hmi-data-logger.js          # SQLite outbox + batch uploader script
```

---

## Opening the Project

1. Open **Haiwell Cloud SCADA Develop** (`v3.50.1.19` or compatible).
2. Load `Project1.hwdev`.
3. Click **Compile**, then run **Online simulation (F5)** or **Download** to the HMI panel.
