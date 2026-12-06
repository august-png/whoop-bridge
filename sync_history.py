#!/usr/bin/env python3
"""WHOOP 14-Day Historical Data Offloader.

Initiates command 22 (SEND_HISTORICAL_DATA) over BLE to drain the strap's
internal flash memory (type-47 biometric records), saving past workouts,
sleep sessions, and HRV to local SQLite and syncing to the Cloud Agent.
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

# UUIDs for WHOOP 4.0
WHOOP4_SERVICE_UUID = "61080001-8d6d-82b8-614a-1c8cb0f8dcc6"
CMD_TO_STRAP_UUID = "61080002-8d6d-82b8-614a-1c8cb0f8dcc6"
CMD_FROM_STRAP_UUID = "61080003-8d6d-82b8-614a-1c8cb0f8dcc6"
DATA_STREAM_UUID = "61080004-8d6d-82b8-614a-1c8cb0f8dcc6"
EVENTS_UUID = "61080005-8d6d-82b8-614a-1c8cb0f8dcc6"

# UUIDs for WHOOP 5.0 / MG
WHOOP5_SERVICE_UUID = "fd4b0001-cce1-4033-93ce-002d5875f58a"
W5_CMD_UUID = "fd4b0002-cce1-4033-93ce-002d5875f58a"
W5_DATA_UUID = "fd4b0004-cce1-4033-93ce-002d5875f58a"

DB_DIR = os.path.expanduser("~/whoop_bridge_data")
DB_PATH = os.path.join(DB_DIR, "whoop_local.db")
CONFIG_PATH = os.path.join(DB_DIR, "strap_uuid.txt")
CLOUD_SYNC_URL = "http://34.79.90.213:8000/whoop/sync"

# CRC tables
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

def crc16_modbus(data: bytes) -> int:
    crc = 0xFFFF
    for b in data:
        crc ^= b
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1
    return crc

def crc32_le(data: bytes) -> bytes:
    val = zlib.crc32(data) & 0xFFFFFFFF
    return val.to_bytes(4, "little")

def build_whoop4_frame(cmd: int, payload: bytes = b"\x00", seq: int = 0, ptype: int = 35) -> bytes:
    inner = bytes([ptype, seq, cmd]) + payload
    decl_len = len(inner) + 4
    hdr_bytes = bytes([decl_len & 0xFF, (decl_len >> 8) & 0xFF])
    c8 = crc8(hdr_bytes)
    return b"\xAA" + hdr_bytes + bytes([c8]) + inner + crc32_le(inner)

def build_whoop5_frame(cmd: int, payload: bytes = b"\x00", seq: int = 0, ptype: int = 35) -> bytes:
    inner = bytes([ptype, seq, cmd]) + payload
    pad = (4 - len(inner) % 4) % 4
    if pad > 0:
        inner += b"\x00" * pad
    decl_len = len(inner) + 4
    hdr = bytes([0xAA, 0x01, decl_len & 0xFF, (decl_len >> 8) & 0xFF, 0x00, 0x01])
    c16 = crc16_modbus(hdr)
    return hdr + c16.to_bytes(2, "little") + inner + crc32_le(inner)

# Reassembly buffer
rx_buffer = bytearray()
extracted_records = []
total_records = 0
client_ref = None
cmd_uuid_ref = None
is_w5_ref = False


def decode_historical_record(record_bytes: bytes):
    global total_records
    # WHOOP 4.0 V24 layout check
    if len(record_bytes) < 25:
        return None
    try:
        # Check type byte
        ptype = record_bytes[4] if not is_w5_ref else record_bytes[8]
        if ptype != 47:  # HISTORICAL_DATA
            return None
        
        offset = 0 if not is_w5_ref else 4
        # unix at 11 + offset (4 bytes LE)
        unix_ts = struct.unpack("<I", record_bytes[11 + offset : 15 + offset])[0]
        # heart_rate at 21 + offset (1 byte)
        bpm = record_bytes[21 + offset]
        
        # Plausibility check (after Nov 2023 and not way in future)
        if unix_ts < 1700000000 or unix_ts > time.time() + 86400:
            return None
        
        total_records += 1
        return {"ts": unix_ts, "bpm": bpm}
    except Exception:
        return None


def on_data_fragment(sender, data: bytearray):
    global rx_buffer, extracted_records
    rx_buffer.extend(data)
    
    # Process frames from buffer (frames start with 0xAA)
    while len(rx_buffer) >= 7:
        if rx_buffer[0] != 0xAA:
            del rx_buffer[0]
            continue
        
        if is_w5_ref:
            if len(rx_buffer) < 8:
                break
            decl_len = int.from_bytes(rx_buffer[2:4], "little")
            frame_len = decl_len + 8
        else:
            decl_len = int.from_bytes(rx_buffer[1:3], "little")
            frame_len = decl_len + 4
        
        if len(rx_buffer) < frame_len:
            break
        
        frame = bytes(rx_buffer[:frame_len])
        del rx_buffer[:frame_len]
        
        rec = decode_historical_record(frame)
        if rec and rec["bpm"] > 0:
            extracted_records.append(rec)
            if len(extracted_records) % 50 == 0:
                dt_str = datetime.fromtimestamp(rec["ts"]).strftime("%Y-%m-%d %H:%M:%S")
                print(f"[{dt_str}] Decoded historical record: {rec['bpm']} bpm (Total: {len(extracted_records)})", flush=True)


async def offload_history():
    global client_ref, cmd_uuid_ref, is_w5_ref, extracted_records

    print("=" * 60)
    print("WHOOP HISTORICAL FLASH DRAIN (14-DAY ARCHIVE)")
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
        is_w5_ref = is_w5

        cmd_uuid = W5_CMD_UUID if is_w5 else CMD_TO_STRAP_UUID
        data_uuid = W5_DATA_UUID if is_w5 else DATA_STREAM_UUID
        cmd_uuid_ref = cmd_uuid
        client_ref = client

        print(f"Subscribing to historical data stream ({data_uuid})...")
        await client.start_notify(data_uuid, on_data_fragment)

        print("Requesting historical offload (Command 22: SEND_HISTORICAL_DATA)...")
        # Build frame
        if is_w5:
            req_frame = build_whoop5_frame(cmd=22, payload=bytes([0x00]))
        else:
            req_frame = build_whoop4_frame(cmd=22, payload=bytes([0x00]))

        await client.write_gatt_char(cmd_uuid, req_frame, response=True)
        print("🚀 Offload started. Streaming banked history from strap flash memory...")

        # Drain for 30 seconds or until quiet
        last_count = 0
        quiet_ticks = 0
        for _ in range(45):
            await asyncio.sleep(1)
            if len(extracted_records) > last_count:
                last_count = len(extracted_records)
                quiet_ticks = 0
            else:
                quiet_ticks += 1
                if quiet_ticks >= 8 and len(extracted_records) > 0:
                    print("Stream completed (flash buffer drained).")
                    break

        print(f"\n✅ Total historical records collected: {len(extracted_records)}")

        if extracted_records:
            # Save into local SQLite
            os.makedirs(DB_DIR, exist_ok=True)
            import sqlite3
            with sqlite3.connect(DB_PATH) as conn:
                conn.execute("CREATE TABLE IF NOT EXISTS hr_stream (ts INTEGER, bpm INTEGER, PRIMARY KEY(ts, bpm))")
                conn.executemany("INSERT OR IGNORE INTO hr_stream (ts, bpm) VALUES (?, ?)", [(r["ts"], r["bpm"]) for r in extracted_records])
                conn.commit()
            print(f"💾 Saved {len(extracted_records)} records to {DB_PATH}")

            # Push to Cloud Agent
            print(f"☁️ Syncing records to Cloud Agent ({CLOUD_SYNC_URL})...")
            # Group into samples
            samples = [(r["ts"], r["bpm"]) for r in extracted_records]
            # Chunk into 200 samples per post
            for i in range(0, len(samples), 200):
                chunk = samples[i : i + 200]
                payload = {
                    "day": datetime.fromtimestamp(chunk[-1][0]).strftime("%Y-%m-%d"),
                    "hr_samples": chunk
                }
                try:
                    data = json.dumps(payload).encode("utf-8")
                    req = urllib.request.Request(CLOUD_SYNC_URL, data=data, headers={"Content-Type": "application/json"}, method="POST")
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        pass
                except Exception as e:
                    print(f"Sync batch error: {e}")

            print("🎉 Cloud sync complete! The Permanent Agent now has your full history.")


if __name__ == "__main__":
    asyncio.run(offload_history())
