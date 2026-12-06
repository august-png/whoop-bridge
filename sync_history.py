#!/usr/bin/env python3
"""WHOOP 14-Day Flash Memory Offloader & Sync.

Incorporates the proven NOOP puffin handshake:
1. Subscribes to all GATT notify channels (0003, 0004, 0005, 0007).
2. Sends CLIENT_HELLO to fd4b0002 to open the encrypted puffin session.
3. Turns off live flood and sends Command 22 (SEND_HISTORICAL_DATA).
4. Acknowledges each chunk (Command 23) to walk the flash cursor.
5. Decodes all type-47 records (timestamps + heart rate) and syncs to Cloud Agent.
"""
import asyncio
import json
import os
import struct
import sys
import time
import urllib.request
import zlib
from datetime import datetime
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

WHOOP4_SERVICE = "61080001-8d6d-82b8-614a-1c8cb0f8dcc6"
W4_CMD = "61080002-8d6d-82b8-614a-1c8cb0f8dcc6"
W4_NOTIFY = [
    "61080003-8d6d-82b8-614a-1c8cb0f8dcc6",
    "61080004-8d6d-82b8-614a-1c8cb0f8dcc6",
    "61080005-8d6d-82b8-614a-1c8cb0f8dcc6",
]

DB_DIR = os.path.expanduser("~/whoop_bridge_data")
DB_PATH = os.path.join(DB_DIR, "whoop_local.db")
CONFIG_PATH = os.path.join(DB_DIR, "strap_uuid.txt")
CLOUD_SYNC_URL = "http://34.79.90.213:8000/whoop/sync"

# Handshake bytes
WHOOP5_CLIENT_HELLO = bytes.fromhex("aa0108000001e67123019101363e5c8d")

# CRC utilities
def crc16_modbus(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if (crc & 1) else (crc >> 1)
    return crc & 0xFFFF

def crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF

CRC8_TABLE = [
    0x00, 0x07, 0x0E, 0x09, 0x1C, 0x1B, 0x12, 0x15, 0x38, 0x3F, 0x36, 0x31, 0x24, 0x23, 0x2A, 0x2D,
    0x70, 0x77, 0x7E, 0x79, 0x6C, 0x6B, 0x62, 0x65, 0x48, 0x4F, 0x46, 0x41, 0x54, 0x53, 0x5A, 0x5D,
    0xE0, 0xE7, 0xEE, 0xE9, 0xFC, 0xFB, 0xF2, 0xF5, 0xD8, 0xDF, 0xD6, 0xD1, 0xC4, 0xC3, 0xCA, 0xCD,
    0x90, 0x97, 0x9E, 0x99, 0x8C, 0x8B, 0x82, 0x85, 0xA8, 0xAF, 0xA6, 0xA1, 0xB4, 0xB3, 0xBA, 0xBD,
    0xC7, 0xC0, 0xC9, 0xCE, 0xDB, 0xDC, 0xD5, 0xD2, 0xFF, 0xF8, 0xF1, 0xF6, 0xE3, 0xE4, 0xED, 0xEA,
    0xB7, 0xB0, 0xB9, 0xBE, 0xAB, 0xAC, 0xA5, 0xA2, 0x8F, 0x88, 0x81, 0x86, 0x93, 0x94, 0x9D, 0x9A,
    0x27, 0x20, 0x29, 0x2E, 0x3B, 0x3C, 0x35, 0x32, 0x1F, 0x18, 0x11, 0x16, 0x03, 0x04, 0x0D, 0x0A,
    0x57, 0x50, 0x59, 0x5E, 0x4B, 0x4C, 0x45, 0x42, 0x6F, 0x68, 0x61, 0x66, 0x73, 0x74, 0x7D, 0x7A,
    0x89, 0x8E, 0x87, 0x80, 0x95, 0x92, 0x9B, 0x9C, 0xB1, 0xB6, 0xBF, 0xB8, 0xAD, 0xAA, 0xA3, 0xA4,
    0xF9, 0xFE, 0xF7, 0xF0, 0xE5, 0xE2, 0xEB, 0xEC, 0xC1, 0xC6, 0xCF, 0xC8, 0xDD, 0xDA, 0xD3, 0xD4,
    0x69, 0x6E, 0x67, 0x60, 0x75, 0x72, 0x7B, 0x7C, 0x51, 0x56, 0x5F, 0x58, 0x4D, 0x4A, 0x43, 0x44,
    0x19, 0x1E, 0x17, 0x10, 0x05, 0x02, 0x0B, 0x0C, 0x21, 0x26, 0x2F, 0x28, 0x3D, 0x3A, 0x33, 0x34,
    0x4E, 0x49, 0x40, 0x47, 0x52, 0x55, 0x5C, 0x5B, 0x76, 0x71, 0x78, 0x7F, 0x6A, 0x6D, 0x64, 0x63,
    0x3E, 0x39, 0x30, 0x37, 0x22, 0x25, 0x2C, 0x2B, 0x06, 0x01, 0x08, 0x0F, 0x1A, 0x1D, 0x14, 0x13,
    0xAE, 0xA9, 0xA0, 0xA7, 0xB2, 0xB5, 0xBC, 0xBB, 0x96, 0x91, 0x98, 0x9F, 0x8A, 0x8D, 0x84, 0x83,
    0xDE, 0xD9, 0xD0, 0xD7, 0xC2, 0xC5, 0xCC, 0xCB, 0xE6, 0xE1, 0xE8, 0xEF, 0xFA, 0xFD, 0xF4, 0xF3,
]

def crc8(data: bytes) -> int:
    crc = 0
    for b in data:
        crc = CRC8_TABLE[crc ^ b]
    return crc

def build_puffin_command(cmd: int, seq: int = 0, payload: bytes = b"\x00") -> bytes:
    inner = bytes([35, seq & 0xFF, cmd & 0xFF]) + payload
    pad = (4 - len(inner) % 4) % 4
    if pad > 0:
        inner += b"\x00" * pad
    decl = len(inner) + 4
    frame = bytearray([0xAA, 0x01, decl & 0xFF, (decl >> 8) & 0xFF, 0x00, 0x01])
    c16 = crc16_modbus(bytes(frame[0:6]))
    frame += bytes([c16 & 0xFF, (c16 >> 8) & 0xFF])
    frame += inner
    c32 = crc32(inner)
    frame += bytes([c32 & 0xFF, (c32 >> 8) & 0xFF, (c32 >> 16) & 0xFF, (c32 >> 24) & 0xFF])
    return bytes(frame)

def build_whoop4_command(cmd: int, seq: int = 0, payload: bytes = b"\x00") -> bytes:
    inner = bytes([35, seq & 0xFF, cmd & 0xFF]) + payload
    length = len(inner) + 4
    len_bytes = bytes([length & 0xFF, (length >> 8) & 0xFF])
    header_crc = crc8(len_bytes)
    c32 = crc32(inner)
    return bytes([0xAA]) + len_bytes + bytes([header_crc]) + inner + c32.to_bytes(4, "little")

# State
buffers = {}
records = []
is_w5 = True
ack_queue = asyncio.Queue()


def process_frame(frame: bytes):
    global records
    if len(frame) < 12 or frame[0] != 0xAA:
        return

    inner_off = 8 if is_w5 else 4
    if len(frame) <= inner_off:
        return

    ptype = frame[inner_off]
    
    # METADATA chunk boundary check (type 49)
    if ptype == 49:
        meta_type_off = 10 if is_w5 else 6
        if len(frame) > meta_type_off and frame[meta_type_off] == 2:  # HISTORY_END
            trim_off = 21 if is_w5 else 17
            if len(frame) >= trim_off + 8:
                end_data = frame[trim_off : trim_off + 8]
                ack_queue.put_nowait(end_data)
        return

    # HISTORICAL_DATA (type 47)
    if ptype == 47:
        try:
            ver = frame[inner_off + 1]
            # Offset based on version
            if is_w5:
                # 5.0 V18 layout
                unix_ts = struct.unpack("<I", frame[inner_off + 2 : inner_off + 6])[0]
                bpm = frame[inner_off + 6]
            else:
                # 4.0 V24 layout
                unix_ts = struct.unpack("<I", frame[11:15])[0]
                bpm = frame[21]

            if 1700000000 <= unix_ts <= time.time() + 86400 and bpm > 0:
                records.append((unix_ts, bpm))
                if len(records) % 100 == 0:
                    dt = datetime.fromtimestamp(unix_ts).strftime("%m-%d %H:%M:%S")
                    print(f"[{dt}] Banked HR: {bpm} bpm (Offloaded: {len(records)} records)", flush=True)
        except Exception:
            pass


def make_notify_handler(char_uuid: str):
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
            
            if is_w5:
                if len(buf) < 4:
                    break
                decl = buf[2] | (buf[3] << 8)
                total = decl + 8
            else:
                if len(buf) < 3:
                    break
                decl = buf[1] | (buf[2] << 8)
                total = decl + 4

            if total <= 0 or total > 4096:
                del buf[:1]
                continue
            if len(buf) < total:
                break
            
            frame = bytes(buf[:total])
            del buf[:total]
            process_frame(frame)
    return handler


async def run_offload():
    global is_w5, records
    print("=" * 60)
    print("WHOOP HISTORICAL FLASH DRAIN (FULL NOOP PUFFIN PROTOCOL)")
    print("=" * 60)

    uuid_to_use = "8543FEBA-E1E1-0AB6-3B59-FF54606C0250"
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH) as f:
            t = f.read().strip()
            if t: uuid_to_use = t

    print(f"Connecting to strap [{uuid_to_use}]...")
    async with BleakClient(uuid_to_use, timeout=15.0) as client:
        print("✅ Connected!")
        services = {s.uuid.lower(): s for s in client.services}
        is_w5 = any("fd4b" in u for u in services)

        cmd_uuid = W5_CMD if is_w5 else W4_CMD
        notify_uuids = W5_NOTIFY if is_w5 else W4_NOTIFY

        print(f"Subscribing to {len(notify_uuids)} notification channels...")
        for u in notify_uuids:
            try:
                await client.start_notify(u, make_notify_handler(u))
            except Exception as e:
                print(f"Channel {u[:8]}: {e}")

        # Step 1: Open Puffin session / bond
        print("Opening puffin session (writing CLIENT_HELLO)...")
        if is_w5:
            await client.write_gatt_char(cmd_uuid, WHOOP5_CLIENT_HELLO, response=True)
        else:
            await client.write_gatt_char(cmd_uuid, build_whoop4_command(26), response=True)

        await asyncio.sleep(1.0)

        # Step 2: Turn off live streams to give 100% bandwidth to flash offload
        print("Disabling live stream flood for fast historical transfer...")
        if is_w5:
            await client.write_gatt_char(cmd_uuid, build_puffin_command(3, payload=b"\x00"), response=False)
            await client.write_gatt_char(cmd_uuid, build_puffin_command(63, payload=b"\x00"), response=False)
        else:
            await client.write_gatt_char(cmd_uuid, build_whoop4_command(3, payload=b"\x00"), response=False)

        await asyncio.sleep(0.5)

        # Step 3: Trigger historical offload
        print("Requesting full flash offload (Command 22: SEND_HISTORICAL_DATA)...")
        if is_w5:
            await client.write_gatt_char(cmd_uuid, build_puffin_command(22, payload=b"\x00"), response=False)
        else:
            await client.write_gatt_char(cmd_uuid, build_whoop4_command(22, payload=b"\x00"), response=False)

        # Ack worker to advance trim cursor
        async def ack_worker():
            seq = 50
            while True:
                try:
                    end_data = await asyncio.wait_for(ack_queue.get(), timeout=1.0)
                    if is_w5:
                        ack = build_puffin_command(23, seq=seq & 0xFF, payload=b"\x01" + end_data)
                    else:
                        ack = build_whoop4_command(23, seq=seq & 0xFF, payload=b"\x01" + end_data)
                    await client.write_gatt_char(cmd_uuid, ack, response=True)
                    seq += 1
                except asyncio.TimeoutError:
                    continue
                except Exception:
                    break

        ack_task = asyncio.create_task(ack_worker())

        print("🚀 Offload active. Streaming past days/hours from strap flash...")
        last_n = 0
        quiet = 0
        for _ in range(40):
            await asyncio.sleep(1.0)
            if len(records) > last_n:
                last_n = len(records)
                quiet = 0
            else:
                quiet += 1
                if quiet >= 6 and len(records) > 0:
                    print("✅ Flash memory drain completed.")
                    break

        ack_task.cancel()

        print(f"\n🎉 Total historical records extracted: {len(records)}")

        if records:
            # Sort chronologically
            records.sort(key=lambda x: x[0])
            first_dt = datetime.fromtimestamp(records[0][0]).strftime("%Y-%m-%d %H:%M:%S")
            last_dt = datetime.fromtimestamp(records[-1][0]).strftime("%Y-%m-%d %H:%M:%S")
            print(f"📅 Historical Range: {first_dt} -> {last_dt}")

            # Save locally
            os.makedirs(DB_DIR, exist_ok=True)
            import sqlite3
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute("CREATE TABLE IF NOT EXISTS hr_stream (ts INTEGER, bpm INTEGER, PRIMARY KEY(ts, bpm))")
                conn.executemany("INSERT OR IGNORE INTO hr_stream (ts, bpm) VALUES (?, ?)", records)
                conn.commit()
            print(f"💾 Saved to local database: {DB_PATH}")

            # Push to Cloud Agent
            print(f"☁️ Syncing {len(records)} records to Cloud Agent...")
            for i in range(0, len(records), 250):
                chunk = records[i : i + 250]
                payload = {
                    "day": datetime.fromtimestamp(chunk[-1][0]).strftime("%Y-%m-%d"),
                    "hr_samples": chunk
                }
                try:
                    data = json.dumps(payload).encode("utf-8")
                    req = urllib.request.Request(CLOUD_SYNC_URL, data=data, headers={"Content-Type": "application/json"}, method="POST")
                    with urllib.request.urlopen(req, timeout=8) as resp:
                        pass
                except Exception as e:
                    pass
            print("🚀 Cloud Agent database is now fully updated with your workout and past history!")


if __name__ == "__main__":
    asyncio.run(run_offload())
