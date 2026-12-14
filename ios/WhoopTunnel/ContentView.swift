import SwiftUI

struct ContentView: View {
    @ObservedObject var btManager: WhoopBluetoothManager
    @ObservedObject var syncManager: CloudSyncManager

    var body: some View {
        ZStack {
            Color(red: 0.05, green: 0.05, blue: 0.08)
                .ignoresSafeArea()

            VStack(spacing: 24) {
                // Header
                HStack {
                    Text("WHOOP TUNNEL")
                        .font(.system(size: 18, weight: .bold, design: .monospaced))
                        .foregroundColor(.white)
                    Spacer()
                    Circle()
                        .fill(btManager.isConnected ? Color.green : Color.orange)
                        .frame(width: 10, height: 10)
                    Text(btManager.isConnected ? "LIVE" : "WAITING")
                        .font(.system(size: 11, weight: .bold))
                        .foregroundColor(btManager.isConnected ? .green : .orange)
                }
                .padding(.horizontal)
                .padding(.top, 16)

                Spacer()

                // Heart Rate Ring
                ZStack {
                    Circle()
                        .stroke(Color.blue.opacity(0.2), lineWidth: 12)
                        .frame(width: 200, height: 200)

                    Circle()
                        .trim(from: 0, to: CGFloat(min(1.0, Double(btManager.currentBPM) / 200.0)))
                        .stroke(
                            LinearGradient(
                                colors: [.blue, .green],
                                startPoint: .topLeading,
                                endPoint: .bottomTrailing
                            ),
                            style: StrokeStyle(lineWidth: 12, lineCap: .round)
                        )
                        .rotationEffect(.degrees(-90))
                        .frame(width: 200, height: 200)

                    VStack(spacing: 4) {
                        Text(btManager.currentBPM > 0 ? "\(btManager.currentBPM)" : "--")
                            .font(.system(size: 64, weight: .black, design: .rounded))
                            .foregroundColor(.white)
                        Text("BPM")
                            .font(.system(size: 14, weight: .bold))
                            .foregroundColor(.gray)
                    }
                }

                Spacer()

                // Telemetry Stats
                VStack(spacing: 12) {
                    HStack {
                        Text("Strap Status:")
                            .foregroundColor(.gray)
                        Spacer()
                        Text(btManager.statusText)
                            .foregroundColor(.white)
                            .bold()
                    }
                    Divider().background(Color.white.opacity(0.1))

                    HStack {
                        Text("Cloud Pipeline:")
                            .foregroundColor(.gray)
                        Spacer()
                        Text(syncManager.lastSyncStatus)
                            .foregroundColor(.green)
                            .bold()
                    }
                    Divider().background(Color.white.opacity(0.1))

                    HStack {
                        Text("Samples Relayed:")
                            .foregroundColor(.gray)
                        Spacer()
                        Text("\(syncManager.syncedCount)")
                            .foregroundColor(.white)
                            .monospacedDigit()
                    }
                }
                .padding()
                .background(Color.white.opacity(0.05))
                .cornerRadius(16)
                .padding(.horizontal)

                // Manual Test Button
                Button(action: {
                    btManager.triggerBuzz()
                }) {
                    HStack {
                        Image(systemName: "waveform.path")
                        Text("⚡ Test Wrist Vibration")
                    }
                    .font(.system(size: 16, weight: .semibold))
                    .foregroundColor(.white)
                    .frame(maxWidth: .infinity)
                    .padding()
                    .background(Color.blue.opacity(0.8))
                    .cornerRadius(16)
                }
                .padding(.horizontal)
                .padding(.bottom, 24)
            }
        }
    }
}
