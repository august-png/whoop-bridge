import Foundation
import CoreBluetooth
import zlib

class WhoopBluetoothManager: NSObject, ObservableObject, CBCentralManagerDelegate, CBPeripheralDelegate {
    @Published var isConnected = false
    @Published var statusText = "Scanning for WHOOP..."
    @Published var currentBPM: Int = 0
    @Published var packetsCount: Int = 0

    private var centralManager: CBCentralManager!
    private var whoopPeripheral: CBPeripheral?
    private var cmdCharacteristic: CBCharacteristic?

    private let whoop5ServiceUUID = CBUUID(string: "fd4b0001-cce1-4033-93ce-002d5875f58a")
    private let w5CmdUUID = CBUUID(string: "fd4b0002-cce1-4033-93ce-002d5875f58a")
    private let hrServiceUUID = CBUUID(string: "180D")
    private let hrMeasurementUUID = CBUUID(string: "2A37")

    private let clientHello = Data([0xAA, 0x01, 0x08, 0x00, 0x00, 0x01, 0xE6, 0x71, 0x23, 0x01, 0x91, 0x01, 0x36, 0x3E, 0x5C, 0x8D])

    var onNewSample: ((Int, Int) -> Void)?

    override init() {
        super.init()
        centralManager = CBCentralManager(
            delegate: self,
            queue: nil,
            options: [CBCentralManagerOptionRestoreIdentifierKey: "com.hermano.whooptunnel.central"]
        )
    }

    func centralManagerDidUpdateState(_ central: CBCentralManager) {
        if central.state == .poweredOn {
            startScanning()
        } else {
            statusText = "Bluetooth Powered Off"
            isConnected = false
        }
    }

    func startScanning() {
        statusText = "Scanning for strap..."
        centralManager.scanForPeripherals(withServices: nil, options: [CBCentralManagerScanOptionAllowDuplicatesKey: false])
    }

    func centralManager(_ central: CBCentralManager, willRestoreState dict: [String : Any]) {
        if let peripherals = dict[CBCentralManagerRestoredStatePeripheralsKey] as? [CBPeripheral], let p = peripherals.first {
            whoopPeripheral = p
            p.delegate = self
        }
    }

    func centralManager(_ central: CBCentralManager, didDiscover peripheral: CBPeripheral, advertisementData: [String : Any], rssi RSSI: NSNumber) {
        let name = (peripheral.name ?? "").lowercased()
        if name.contains("whoop") {
            centralManager.stopScan()
            whoopPeripheral = peripheral
            peripheral.delegate = self
            statusText = "Connecting to \(peripheral.name ?? "WHOOP")..."
            centralManager.connect(peripheral, options: [
                CBConnectPeripheralOptionNotifyOnConnectionKey: true,
                CBConnectPeripheralOptionNotifyOnDisconnectionKey: true
            ])
        }
    }

    func centralManager(_ central: CBCentralManager, didConnect peripheral: CBPeripheral) {
        isConnected = true
        statusText = "Connected to \(peripheral.name ?? "Strap")"
        peripheral.discoverServices([whoop5ServiceUUID, hrServiceUUID])
    }

    func centralManager(_ central: CBCentralManager, didDisconnectPeripheral peripheral: CBPeripheral, error: Error?) {
        isConnected = false
        cmdCharacteristic = nil
        statusText = "Disconnected. Reconnecting..."
        startScanning()
    }

    func peripheral(_ peripheral: CBPeripheral, didDiscoverServices error: Error?) {
        guard let services = peripheral.services else { return }
        for service in services {
            peripheral.discoverCharacteristics(nil, for: service)
        }
    }

    func peripheral(_ peripheral: CBPeripheral, didDiscoverCharacteristicsFor service: CBService, error: Error?) {
        guard let characteristics = service.characteristics else { return }
        for char in characteristics {
            if char.uuid == hrMeasurementUUID {
                peripheral.setNotifyValue(true, for: char)
            }
            if char.uuid == w5CmdUUID {
                cmdCharacteristic = char
                // Send Client Hello to initialize Puffin session
                peripheral.writeValue(clientHello, for: char, type: .withResponse)
            }
        }
    }

    func peripheral(_ peripheral: CBPeripheral, didUpdateValueFor characteristic: CBCharacteristic, error: Error?) {
        guard let data = characteristic.value, !data.isEmpty else { return }

        if characteristic.uuid == hrMeasurementUUID {
            let flags = data[0]
            let is16Bit = (flags & 0x01) != 0
            var bpm = 0
            if is16Bit && data.count >= 3 {
                bpm = Int(data[1]) | (Int(data[2]) << 8)
            } else if data.count >= 2 {
                bpm = Int(data[1])
            }

            if bpm > 0 {
                DispatchQueue.main.async {
                    self.currentBPM = bpm
                    self.packetsCount += 1
                }
                let ts = Int(Date().timeIntervalSince1970)
                onNewSample?(ts, bpm)
            }
        }
    }

    // Hardware Commands (Vibration and RTC Alarms)
    func triggerBuzz() {
        guard let p = whoopPeripheral, let c = cmdCharacteristic else { return }
        let buzzBody = Data([0x01, 47, 152, 0, 0, 0, 0, 0, 0, 0, 0, 2])
        let frame = buildPuffinCommand(cmd: 0x13, payload: buzzBody)
        p.writeValue(frame, for: c, type: .withResponse)
    }

    func setHardwareAlarm(epochSeconds: UInt32) {
        guard let p = whoopPeripheral, let c = cmdCharacteristic else { return }
        var body = Data([0x04, 0x01])
        var secLE = epochSeconds.littleEndian
        withUnsafeBytes(of: &secLE) { body.append(contentsOf: $0) }
        var subsec: UInt16 = 0
        withUnsafeBytes(of: &subsec) { body.append(contentsOf: $0) }
        body.append(contentsOf: [47, 152, 0, 0, 0, 0, 0, 0, 0x00, 0x00, 0x07, 30])
        let frame = buildPuffinCommand(cmd: 66, payload: body)
        p.writeValue(frame, for: c, type: .withResponse)
    }

    // Puffin Protocol Math
    private func crc16Modbus(_ data: Data) -> UInt16 {
        var crc: UInt16 = 0xFFFF
        for byte in data {
            crc ^= UInt16(byte)
            for _ in 0..<8 {
                if (crc & 1) != 0 {
                    crc = (crc >> 1) ^ 0xA001
                } else {
                    crc >>= 1
                }
            }
        }
        return crc
    }

    private func buildPuffinCommand(cmd: UInt8, seq: UInt8 = 1, payload: Data = Data([0x00])) -> Data {
        var inner = Data([35, seq, cmd])
        inner.append(payload)
        let pad = (4 - (inner.count % 4)) % 4
        if pad > 0 {
            inner.append(Data(repeating: 0, count: pad))
        }
        let decl = UInt16(inner.count + 4)
        var frame = Data([0xAA, 0x01, UInt8(decl & 0xFF), UInt8((decl >> 8) & 0xFF), 0x00, 0x01])
        let c16 = crc16Modbus(frame.prefix(6))
        frame.append(UInt8(c16 & 0xFF))
        frame.append(UInt8((c16 >> 8) & 0xFF))
        frame.append(inner)
        let c32 = UInt32(zlib.crc32(0, [UInt8](inner), uInt(inner.count)))
        withUnsafeBytes(of: c32.littleEndian) { frame.append(contentsOf: $0) }
        return frame
    }
}
