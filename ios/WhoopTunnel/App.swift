import SwiftUI

@main
struct WhoopTunnelApp: App {
    @StateObject private var btManager = WhoopBluetoothManager()
    @StateObject private var syncManager: CloudSyncManager

    init() {
        let bt = WhoopBluetoothManager()
        _btManager = StateObject(wrappedValue: bt)
        _syncManager = StateObject(wrappedValue: CloudSyncManager(btManager: bt))
    }

    var body: some Scene {
        WindowGroup {
            ContentView(btManager: btManager, syncManager: syncManager)
        }
    }
}
