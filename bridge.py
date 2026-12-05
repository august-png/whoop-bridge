#!/usr/bin/env python3
"""WHOOP Permanent Background Bridge Daemon.

- Auto-reconnects to your pinned strap UUID without needing pairing mode or taps.
- Runs silently in the background via macOS launchd.
- Automatically saves live HR into local SQLite database.
"""
import asyncio
import os
import sqlite3
import sys
import time
from datetime import datetime
from bleak import BleakScanner, BleakClient

HR_UUID = "00002a37-0000-1000-8000-00805f9b34fb"
DB_DIR = os.path.expanduser("~/whoop_bridge_data")
DB_PATH = os.path.join(DB_DIR, "whoop_local.db")
CONFIG_PATH = os.path.join(DB_DIR, "strap_uuid.txt")


def get_pinned_uuid() -> str:
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "r") as f:
            val = f.read().strip()
            if val:
                return val
    # Default discovered UUID from earlier connection
    return "8543FEBA-E1E1-0AB6-3B59-FF54606C0250"


def save_pinned_uuid(uuid_str: str):
    os.makedirs(DB_DIR, exist_ok=True)
    with open(CONFIG_PATH, "w") as f:
        f.write(uuid_str.strip())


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


def hr_notification_handler(sender, data: bytearray):
    flags = data[0]
    is_16bit = bool(flags & 0x01)
    if is_16bit and len(data) >= 3:
        bpm = int.from_bytes(data[1:3], byteorder="little")
    elif len(data) >= 2:
        bpm = data[1]
    else:
        return

    ts = int(time.time())
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("INSERT OR IGNORE INTO hr_stream (ts, bpm) VALUES (?, ?)", (ts, bpm))
        conn.commit()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Live HR: {bpm} bpm (saved to DB)")


async def permanent_loop():
    init_local_db()
    strap_uuid = get_pinned_uuid()
    save_pinned_uuid(strap_uuid)

    print("=" * 55)
    print("WHOOP PERMANENT BACKGROUND BRIDGE")
    print(f"Target Strap UUID: {strap_uuid}")
    print(f"Local Database:   {DB_PATH}")
    print("Zero-touch: No strap tapping or pairing mode required.")
    print("=" * 55)

    while True:
        try:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Attempting direct connection to {strap_uuid}...")
            # Direct CoreBluetooth retrieval by UUID - no broadcast scan required
            async with BleakClient(strap_uuid, timeout=12.0) as client:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Connected to strap! Subscribing to vitals...")
                await client.start_notify(HR_UUID, hr_notification_handler)
                
                while client.is_connected:
                    await asyncio.sleep(2)
                
                print(f"[{datetime.now().strftime('%H:%M:%S')}] Connection lost. Reconnecting silently...")
        except Exception as e:
            # Strap out of range or in sleep state - wait 5s and retry quietly
            await asyncio.sleep(5)


if __name__ == "__main__":
    try:
        asyncio.run(permanent_loop())
    except KeyboardInterrupt:
        print("\nBridge stopped.")
