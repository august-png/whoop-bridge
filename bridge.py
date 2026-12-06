#!/usr/bin/env python3
"""WHOOP Unified Autonomous Daemon with Two-Way Over-the-Air Command Execution.

Capabilities:
1. Direct CoreBluetooth link using pinned strap UUID (zero-touch).
2. Live HR stream logging to local SQLite and cloud server.
3. Over-the-Air Command Execution (polls Cloud Agent for actions like set_alarm, sync_history).
4. Automatic RTC clock synchronization on connect.
5. Complete 14-day flash historical offloader with multi-channel notify and cursor ACKs.
"""
import asyncio
import json
import os
import sqlite3
import struct
import sys
import time
import urllib.request
import zlib
from datetime import datetime, timedelta
from bleak import BleakScanner, BleakClient

# UUIDs
WHOOP5_SERVICE = "fd4b0001-cce1-4033-93ce-002d5875f58a"
W5_CMD = "fd4b0002-cce1-4033-93ce-002d5875f58a"
W5_NOTIFY = [
    "fd4b0003-cce1-4033-93ce-002d5875f58a",
    "fd4b0004-cce1-4033-93ce-002d5875f58a",
    "fd4b0005-cce1-4033-93ce-002d5875f58a",
    "fd4b0007-cce1-4033-93ce-002d5875f58a",
]
HR_UUID = "00002a37-0000-1000-8000-00805f9b34fb"

DB_DIR = os.path.expanduser("~/whoop_bridge_data")
DB_PATH = os.path.join(DB_DIR, "whoop_local.db")
CONFIG_PATH = os.path.join(DB_DIR, "strap_uuid.txt")

CLOUD_HOST = "http://34.79.90.213:8000"
CLOUD_SYNC_URL = f"{CLOUD_HOST}/whoop/sync"
CLOUD_CMD_URL = f"{CLOUD_HOST}/whoop/commands"
CLOUD_RES_URL = f"{CLOUD_HOST}/whoop/command_result"

WHOOP5_CLIENT_HELLO = bytes.fromhex("aa0108000001e67123019101363e5c8d")

# Globals
latest_bpm = None
hr_buffer = []
client_global = None
ack_queue = asyncio.Queue()
history_records = []
is_offloading = False

# CRC Helpers
def crc16_modbus(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if (crc & 1) else (crc >> 1)
    return crc & 0xFFFF

def crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF

def build_puffin_command(cmd: int, seq: int = 1, payload: bytes = b"\x00") -> bytes:
    inner = bytes([35, seq & 0xFF, cmd & 0xFF]) + payload
    pad = (4 - len(inner) % 4) % 4
    if pad > 0:
        inner += b"\x00" * pad
    decl = len(inner) + 4
    frame = bytearray([0xAA, 0x01, decl & 0xFF, (decl >> 8) & 0xFF, 0x00, 0x01])
    c16 = crc16_modbus(bytes(frame[0:6]))
    frame += bytes([c16 & 0xFF, (c16 >> 8) & 0xFF])
    frame += inner
    c32_val = crc32(inner)
    frame += bytes([c32_val & 0xFF, (c32_val >> 8) & 0xFF, (c32_val >> 16) & 0xFF, (c32_val >> 24) & 0xFF])
    return bytes(frame)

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

def live_hr_handler(sender, data: bytearray):
    global latest_bpm, hr_buffer, is_offloading
    if is_offloading:
        return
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
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Live HR: {bpm} bpm", flush=True)

def notify_frame_handler(char_uuid: str):
    buf = bytearray()
    def handler(sender, data: bytearray):
        nonlocal buf
        buf.extend(data)
        while True:
            sof = buf.find(0xAA)
            if sof == -1:
                buf.clear()
                break
            if sof > 0:
                del buf[:sof]
            if len(buf) < 4:
                break
            decl = buf[2] | (buf[3] << 8)
            total = decl + 8
            if total <= 0 or total > 4096:
                del buf[:1]
                continue
            if len(buf) < total:
                break
            frame = bytes(buf[:total])
            del buf[:total]
            process_incoming_frame(frame)
    return handler

def process_incoming_frame(frame: bytes):
    global history_records, ack_queue
    if len(frame) < 12 or frame[0] != 0xAA:
        return
    ptype = frame[8]
    if ptype == 49:  # METADATA
        if len(frame) > 10 and frame[10] == 2:  # HISTORY_END
            if len(frame) >= 29:
                end_data = frame[21:29]
                ack_queue.put_nowait(end_data)
        return
    if ptype == 47:  # HISTORICAL_DATA
        try:
            unix_ts = struct.unpack("<I", frame[10:14])[0]
            bpm = frame[14]
            if 1700000000 <= unix_ts <= time.time() + 86400 and bpm > 0:
                history_records.append((unix_ts, bpm))
                if len(history_records) % 100 == 0:
                    dt = datetime.fromtimestamp(unix_ts).strftime("%m-%d %H:%M:%S")
                    print(f"[{dt}] Offloaded History: {bpm} bpm ({len(history_records)} records)", flush=True)
        except Exception:
            pass

async def sync_rtc_clock(client: BleakClient):
    """Sets the strap Real-Time Clock to the current Unix timestamp."""
    now_ts = int(time.time())
    body = now_ts.to_bytes(4, "little") + bytes(4)  # 8 bytes LE
    frame = build_puffin_command(cmd=10, payload=body)
    try:
        await client.write_gatt_char(W5_CMD, frame, response=True)
        print(f"🕒 Strap RTC Clock Synchronized to: {now_ts}", flush=True)
    except Exception as e:
        print(f"Clock sync error: {e}", flush=True)

async def arm_strap_alarm(client: BleakClient, wake_epoch_ms: int):
    """Arms the on-board RTC hardware alarm (cmd 66)."""
    seconds = int(wake_epoch_ms // 1000)
    subseconds = int((wake_epoch_ms % 1000) * 32768 // 1000)
    effects = bytes([47, 152, 0, 0, 0, 0, 0, 0])
    body = (
        bytes([0x04, 0x01])
        + seconds.to_bytes(4, "little")
        + subseconds.to_bytes(2, "little")
        + effects
        + bytes([0x00, 0x00, 0x07, 30])
    )
    frame = build_puffin_command(cmd=66, payload=body)
    await client.write_gatt_char(W5_CMD, frame, response=True)
    dt_str = datetime.fromtimestamp(seconds).strftime("%A at %I:%M %p")
    print(f"⏰ HARDWARE ALARM ARMED for {dt_str}!", flush=True)
    return dt_str

async def execute_flash_offload(client: BleakClient):
    """Drains the 14-day flash buffer with cursor ACKs."""
    global is_offloading, history_records, ack_queue
    is_offloading = True
    history_records.clear()
    print("🚀 Triggering full historical offload (Command 22)...", flush=True)

    # Sync clock first
    await sync_rtc_clock(client)

    # Turn off realtime flood
    await client.write_gatt_char(W5_CMD, build_puffin_command(3, payload=b"\x00"), response=False)
    await client.write_gatt_char(W5_CMD, build_puffin_command(63, payload=b"\x00"), response=False)
    await asyncio.sleep(0.5)

    # Request offload
    await client.write_gatt_char(W5_CMD, build_puffin_command(22, payload=b"\x00"), response=False)

    async def ack_runner():
        seq = 50
        while is_offloading:
            try:
                end_data = await asyncio.wait_for(ack_queue.get(), timeout=1.0)
                ack = build_puffin_command(23, seq=seq & 0xFF, payload=b"\x01" + end_data)
                await client.write_gatt_char(W5_CMD, ack, response=True)
                seq += 1
            except asyncio.TimeoutError:
                continue
            except Exception:
                break

    ack_t = asyncio.create_task(ack_runner())

    last_n = 0
    quiet = 0
    for _ in range(45):
        await asyncio.sleep(1.0)
        if len(history_records) > last_n:
            last_n = len(history_records)
            quiet = 0
        else:
            quiet += 1
            if quiet >= 8 and len(history_records) > 0:
                break

    is_offloading = False
    ack_t.cancel()

    # Re-enable live HR
    try:
        await client.write_gatt_char(W5_CMD, build_puffin_command(3, payload=b"\x01"), response=False)
    except Exception:
        pass

    print(f"✅ Historical drain completed: {len(history_records)} records.", flush=True)

    if history_records:
        history_records.sort(key=lambda x: x[0])
        # Save to local SQLite
        with sqlite3.connect(DB_PATH) as conn:
            conn.executemany("INSERT OR IGNORE INTO hr_stream (ts, bpm) VALUES (?, ?)", history_records)
            conn.commit()

        # Push to cloud
        for i in range(0, len(history_records), 250):
            chunk = history_records[i : i + 250]
            payload = {
                "day": datetime.fromtimestamp(chunk[-1][0]).strftime("%Y-%m-%d"),
                "hr_samples": chunk
            }
            try:
                data = json.dumps(payload).encode("utf-8")
                req = urllib.request.Request(CLOUD_SYNC_URL, data=data, headers={"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=8):
                    pass
            except Exception:
                pass

    return len(history_records)

async def cloud_polling_worker(client: BleakClient):
    """Periodically pushes live metrics and polls for over-the-air commands."""
    global hr_buffer, latest_bpm
    while client.is_connected:
        await asyncio.sleep(10)
        
        # 1. Push live HR
        if latest_bpm is not None and not is_offloading:
            batch = list(hr_buffer)
            hr_buffer.clear()
            payload = {
                "live_hr": latest_bpm,
                "day": datetime.now().strftime("%Y-%m-%d"),
                "hr_samples": batch[-30:] if batch else []
            }
            try:
                data = json.dumps(payload).encode("utf-8")
                req = urllib.request.Request(CLOUD_SYNC_URL, data=data, headers={"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=5):
                    pass
            except Exception:
                pass

        # 2. Poll for pending commands
        try:
            req = urllib.request.Request(CLOUD_CMD_URL, method="GET")
            with urllib.request.urlopen(req, timeout=5) as resp:
                cmds = json.loads(resp.read().decode("utf-8"))
                for c in cmds:
                    cid = c.get("id")
                    action = c.get("action")
                    payload = c.get("payload") or {}

                    print(f"📥 Received OTA command: {action} (ID: {cid})", flush=True)

                    if action == "set_alarm":
                        wake_epoch = payload.get("wake_epoch_ms")
                        if not wake_epoch:
                            # Default 10 AM tomorrow
                            target = datetime.now().replace(hour=10, minute=0, second=0, microsecond=0)
                            if target <= datetime.now():
                                target += timedelta(days=1)
                            wake_epoch = int(target.timestamp() * 1000)

                        dt_str = await arm_strap_alarm(client, wake_epoch)
                        res_payload = {"id": cid, "status": "success", "detail": f"Alarm armed for {dt_str}"}

                    elif action == "sync_history":
                        count = await execute_flash_offload(client)
                        res_payload = {"id": cid, "status": "success", "detail": f"Drained {count} historical records"}

                    elif action == "buzz":
                        # Maverick buzz
                        buzz_body = bytes([0x01, 47, 152, 0, 0, 0, 0, 0, 0, 0, 0, 2])
                        await client.write_gatt_char(W5_CMD, build_puffin_command(0x13, payload=buzz_body), response=True)
                        res_payload = {"id": cid, "status": "success", "detail": "Haptic buzz executed"}
                    else:
                        res_payload = {"id": cid, "status": "unknown_action"}

                    # Report result back to cloud
                    try:
                        rdata = json.dumps(res_payload).encode("utf-8")
                        rreq = urllib.request.Request(CLOUD_RES_URL, data=rdata, headers={"Content-Type": "application/json"}, method="POST")
                        with urllib.request.urlopen(rreq, timeout=5):
                            pass
                    except Exception:
                        pass
        except Exception:
            pass

async def main_loop():
    init_local_db()
    strap_uuid = get_pinned_uuid()
    print("=" * 60, flush=True)
    print("WHOOP TWO-WAY AUTONOMOUS BACKGROUND DAEMON", flush=True)
    print(f"Target Strap: {strap_uuid}", flush=True)
    print(f"Cloud Hub:    {CLOUD_HOST}", flush=True)
    print("=" * 60, flush=True)

    while True:
        try:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Connecting to strap {strap_uuid}...", flush=True)
            async with BleakClient(strap_uuid, timeout=15.0) as client:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Connected to WHOOP!", flush=True)

                # Subscribe to all channels
                for u in W5_NOTIFY:
                    try:
                        await client.start_notify(u, notify_frame_handler(u))
                    except Exception:
                        pass
                
                try:
                    await client.start_notify(HR_UUID, live_hr_handler)
                except Exception:
                    pass

                # Open puffin session
                await client.write_gatt_char(W5_CMD, WHOOP5_CLIENT_HELLO, response=True)
                await asyncio.sleep(0.5)

                # Sync clock automatically on every connect
                await sync_rtc_clock(client)

                # Start background command poller
                poller_task = asyncio.create_task(cloud_polling_worker(client))

                while client.is_connected:
                    await asyncio.sleep(2)

                poller_task.cancel()
                print("Connection lost. Reconnecting silently...", flush=True)
        except Exception:
            await asyncio.sleep(5)

if __name__ == "__main__":
    try:
        asyncio.run(main_loop())
    except KeyboardInterrupt:
        print("\nDaemon stopped.", flush=True)
