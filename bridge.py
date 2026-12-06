#!/usr/bin/env python3
"""WHOOP Permanent Background Bridge Daemon with Auto-Sync to Cloud Agent."""
import asyncio
import json
import os
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime
from bleak import BleakScanner, BleakClient

HR_UUID = "00002a37-0000-1000-8000-00805f9b34fb"
DB_DIR = os.path.expanduser("~/whoop_bridge_data")
DB_PATH = os.path.join(DB_DIR, "whoop_local.db")
CONFIG_PATH = os.path.join(DB_DIR, "strap_uuid.txt")
CLOUD_SYNC_URL = "http://34.79.90.213:8000/whoop/sync"

latest_bpm = None
hr_buffer = []


def get_pinned_uuid() -> str:
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "r") as f:
            val = f.read().strip()
            if val:
                return val
    return "8543FEBA-E1E1-0AB6-3B59-FF54606C0250"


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
    global latest_bpm, hr_buffer
    flags = data[0]
    is_16bit = bool(flags & 0x01)
    if is_16bit and len(data) >= 3:
        bpm = int.from_bytes(data[1:3], byteorder="little")
    elif len(data) >= 2:
        bpm = data[1]
    else:
        return

    ts = int(time.time())
    latest_bpm = bpm
    hr_buffer.append((ts, bpm))

    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("INSERT OR IGNORE INTO hr_stream (ts, bpm) VALUES (?, ?)", (ts, bpm))
        conn.commit()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Live HR: {bpm} bpm (saved to DB)", flush=True)


async def cloud_sync_worker():
    global hr_buffer, latest_bpm
    while True:
        await asyncio.sleep(10)
        if latest_bpm is not None:
            batch = list(hr_buffer)
            hr_buffer.clear()
            payload = {
                "live_hr": latest_bpm,
                "day": datetime.now().strftime("%Y-%m-%d"),
                "hr_samples": batch[-30:] if batch else []
            }
            try:
                data = json.dumps(payload).encode("utf-8")
                req = urllib.request.Request(
                    CLOUD_SYNC_URL,
                    data=data,
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )
                with urllib.request.urlopen(req, timeout=5) as resp:
                    pass
            except Exception as e:
                pass


async def permanent_loop():
    init_local_db()
    strap_uuid = get_pinned_uuid()
    print("=" * 55, flush=True)
    print("WHOOP PERMANENT BACKGROUND BRIDGE", flush=True)
    print(f"Target Strap: {strap_uuid}", flush=True)
    print(f"Local DB:     {DB_PATH}", flush=True)
    print(f"Cloud Sync:   {CLOUD_SYNC_URL}", flush=True)
    print("=" * 55, flush=True)

    asyncio.create_task(cloud_sync_worker())

    while True:
        try:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Attempting direct connection to {strap_uuid}...", flush=True)
            async with BleakClient(strap_uuid, timeout=12.0) as client:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Connected to strap! Subscribing to vitals...", flush=True)
                await client.start_notify(HR_UUID, hr_notification_handler)
                while client.is_connected:
                    await asyncio.sleep(2)
                print(f"[{datetime.now().strftime('%H:%M:%S')}] Connection lost. Reconnecting silently...", flush=True)
        except Exception:
            await asyncio.sleep(5)


if __name__ == "__main__":
    try:
        asyncio.run(permanent_loop())
    except KeyboardInterrupt:
        print("\nBridge stopped.", flush=True)
