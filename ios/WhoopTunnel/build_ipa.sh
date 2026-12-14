#!/usr/bin/env bash
set -e

DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$DIR"

echo "=========================================="
echo "Compiling WhoopTunnel iOS IPA"
echo "=========================================="

SDK_PATH=$(xcrun --sdk iphoneos --show-sdk-path 2>/dev/null || echo "")

if [ -z "$SDK_PATH" ]; then
    echo "Error: Xcode iOS SDK not found. Make sure Xcode is installed or run: xcode-select -s /Applications/Xcode.app"
    exit 1
fi

TARGET="arm64-apple-ios16.0"

echo "Compiling native Swift sources for $TARGET..."
xcrun --sdk iphoneos swiftc \
  -target "$TARGET" \
  -sdk "$SDK_PATH" \
  -O \
  App.swift ContentView.swift WhoopBluetoothManager.swift CloudSyncManager.swift \
  -o WhoopTunnel \
  -framework UIKit \
  -framework SwiftUI \
  -framework CoreBluetooth

echo "Packaging Payload bundle..."
rm -rf Payload WhoopTunnel.ipa
mkdir -p Payload/WhoopTunnel.app
cp WhoopTunnel Info.plist Payload/WhoopTunnel.app/

echo "Zipping into WhoopTunnel.ipa..."
zip -q -r WhoopTunnel.ipa Payload/

rm -rf Payload WhoopTunnel

echo "=========================================="
echo "🎯 SUCCESS: WhoopTunnel.ipa generated!"
echo "Path: $DIR/WhoopTunnel.ipa"
echo "AirDrop this file to your iPhone and open in SideStore."
echo "=========================================="
