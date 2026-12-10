#!/usr/bin/env python3
"""WHOOP Raw Packet Diagnostic: Logs every raw BLE frame to diagnose flash offload."""
import asyncio
import os
import sys
import time
from bleak import BleakScanner, BleakClient

W5_CMD = "fd4b0002-cce1-4033-93ce-002d5875f58a"
W5_NOTIFY = [
    "fd4b0003-cce1-4033-93ce-002d5875f58a",
    "fd4b0004-cce1-4033-93ce-002d5875f58a",
    "fd4b0005-cce1-4033-93ce-002d5875f58a",
    "fd4b0007-cce1-4033-93ce-002d5875f58a",
]
WHOOP5_CLIENT_HELLO = bytes.fromhex("aa0108000001e67123019101363e5c8d")
CONFIG_PATH = os.path.expanduser("~/whoop_bridge_data/strap_uuid.txt")

packet_count = 0

def make_handler(uuid_str):
    def callback(sender, data: bytearray):
        global packet_count
        packet_count += 1
        print(f"[{uuid_str[-4:]}] {len(data)}B: {data.hex()[:60]}...", flush=True)
    return callback

async def main():
    strap_uuid = "8543FEBA-E1E1-0AB6-3B59-FF54606C0250"
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH) as f:
            t = f.read().strip()
            if t: strap_uuid = t

    print(f"Connecting to {strap_uuid}...")
    async with BleakClient(strap_uuid, timeout=15.0) as client:
        print("Connected! Subscribing to all 4 channels...")
        for u in W5_NOTIFY:
            await client.start_notify(u, make_handler(u))

        print("Writing CLIENT_HELLO...")
        await client.write_gatt_char(W5_CMD, WHOOP5_CLIENT_HELLO, response=True)
        await asyncio.sleep(1.0)

        print("Sending SEND_HISTORICAL_DATA (22) with response...")
        # puffin frame for cmd 22: inner=[35, seq=1, 22, 0] -> decl=8
        # frame: aa 01 08 00 00 01 [crc16] 23 01 16 00 [crc32]
        # Let's import our build_puffin_command
        from bridge import build_puffin_command
        frame = build_puffin_command(22, seq=1, payload=b"\x00")
        await client.write_gatt_char(W5_CMD, frame, response=True)
        print("Waiting 10s for incoming frames...")
        for i in range(10):
            await asyncio.sleep(1)
            print(f"Sec {i+1}: total packets received = {packet_count}")

if __name__ == "__main__":
    asyncio.run(main())
