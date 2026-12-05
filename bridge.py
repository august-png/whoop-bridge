#!/usr/bin/env python3
"""WHOOP Safe Local Bridge Daemon.

Zero remote code execution capability.
Only talks to WHOOP over Bluetooth Low Energy (BLE) and logs biometrics locally.
"""
import asyncio
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone

try:
    from bleak import BleakScanner, BleakClient
except ImportError:
    print("Error: 'bleak' is required. Run: pip install bleak")
    sys.exit(1)

# Standard Bluetooth SIG Heart Rate Service UUID
HR_SERVICE_UUID = "0000180d-0000-1000-8000-00805f9b34fb"
HR_MEASUREMENT_UUID = "00002a37-0000-1000-8000-00805f9b34fb"

# Storage
DB_DIR = os.path.expanduser("~/whoop_bridge_data")
DB_PATH = os.path.join(DB_DIR, "whoop_local.db")


def init_local_db():
    os.makedirs(DB_DIR, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS hr_stream (
                ts INTEGER,
                bpm INTEGER,
                PRIMARY KEY(ts, bpm)
            )
        """)
        conn.commit()


def save_hr_reading(bpm: int):
    ts = int(time.time())
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("INSERT OR IGNORE INTO hr_stream (ts, bpm) VALUES (?, ?)", (ts, bpm))
        conn.commit()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Live HR: {bpm} bpm (saved to DB)")


def hr_notification_handler(sender, data: bytearray):
    # Standard BT SIG 0x2A37 Heart Rate Measurement format
    flags = data[0]
    is_16bit = bool(flags & 0x01)
    if is_16bit and len(data) >= 3:
        bpm = int.from_bytes(data[1:3], byteorder="little")
    elif len(data) >= 2:
        bpm = data[1]
    else:
        return
    save_hr_reading(bpm)


async def run_bridge():
    init_local_db()
    print("=" * 50)
    print("WHOOP SAFE LOCAL BRIDGE")
    print(f"Local Database: {DB_PATH}")
    print("=" * 50)
    print("Scanning for WHOOP strap...")

    devices = await BleakScanner.discover(timeout=7.0)
    whoop_device = None
    for d in devices:
        name = (d.name or "").lower()
        if "whoop" in name:
            whoop_device = d
            break

    if not whoop_device:
        print("No WHOOP found in pairing mode.")
        print("Tip: Close the official WHOOP phone app, then tap your strap repeatedly until LEDs pulse blue.")
        return

    print(f"Found WHOOP: {whoop_device.name} [{whoop_device.address}]")
    print("Connecting...")

    async with BleakClient(whoop_device.address) as client:
        print("Connected!")
        await client.start_notify(HR_MEASUREMENT_UUID, hr_notification_handler)
        print("Streaming live vitals. Press Ctrl+C to stop.")
        while client.is_connected:
            await asyncio.sleep(1)


if __name__ == "__main__":
    try:
        asyncio.run(run_bridge())
    except KeyboardInterrupt:
        print("\nBridge stopped cleanly.")
