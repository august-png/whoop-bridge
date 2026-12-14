import Foundation

class CloudSyncManager: ObservableObject {
    @Published var lastSyncStatus = "Connecting..."
    @Published var syncedCount = 0

    private let cloudHost = "http://34.79.90.213:8000"
    private var sampleBuffer: [[Int]] = []
    private var timer: Timer?
    private weak var btManager: WhoopBluetoothManager?

    init(btManager: WhoopBluetoothManager) {
        self.btManager = btManager

        btManager.onNewSample = { [weak self] ts, bpm in
            self?.sampleBuffer.append([ts, bpm])
        }

        startSyncLoop()
    }

    func startSyncLoop() {
        timer = Timer.scheduledTimer(withTimeInterval: 5.0, repeats: true) { [weak self] _ in
            self?.tick()
        }
    }

    private func tick() {
        sendBufferedSamples()
        pollCommands()
    }

    private func sendBufferedSamples() {
        guard let bt = btManager, bt.isConnected, !sampleBuffer.isEmpty else { return }

        let batch = Array(sampleBuffer.suffix(30))
        sampleBuffer.removeAll()

        let payload: [String: Any] = [
            "live_hr": bt.currentBPM,
            "day": formatDate(Date()),
            "hr_samples": batch
        ]

        guard let url = URL(string: "\(cloudHost)/whoop/sync"),
              let httpBody = try? JSONSerialization.data(withJSONObject: payload) else { return }

        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.httpBody = httpBody

        URLSession.shared.dataTask(with: request) { [weak self] _, response, error in
            DispatchQueue.main.async {
                if let httpRes = response as? HTTPURLResponse, httpRes.statusCode == 200 {
                    self?.lastSyncStatus = "Live Synced (\(formatTime(Date())))"
                    self?.syncedCount += batch.count
                } else {
                    self?.lastSyncStatus = "Sync Error: \(error?.localizedDescription ?? "Network")"
                }
            }
        }.resume()
    }

    private func pollCommands() {
        guard let url = URL(string: "\(cloudHost)/whoop/commands") else { return }

        URLSession.shared.dataTask(with: url) { [weak self] data, _, _ in
            guard let self = self, let data = data,
                  let jsonArray = try? JSONSerialization.jsonObject(with: data) as? [[String: Any]] else { return }

            for cmd in jsonArray {
                guard let cid = cmd["id"] as? String,
                      let action = cmd["action"] as? String else { continue }

                var status = "success"
                var detail = ""

                if action == "buzz" {
                    self.btManager?.triggerBuzz()
                    detail = "Haptic buzz executed on wrist"
                } else if action == "set_alarm", let payload = cmd["payload"] as? [String: Any],
                          let epoch = payload["wake_epoch_ms"] as? Double {
                    self.btManager?.setHardwareAlarm(epochSeconds: UInt32(epoch / 1000))
                    detail = "RTC Alarm set"
                } else {
                    status = "unknown_action"
                }

                self.reportResult(id: cid, status: status, detail: detail)
            }
        }.resume()
    }

    private func reportResult(id: String, status: String, detail: String) {
        guard let url = URL(string: "\(cloudHost)/whoop/command_result") else { return }
        let resPayload: [String: Any] = ["id": id, "status": status, "detail": detail]
        guard let body = try? JSONSerialization.data(withJSONObject: resPayload) else { return }

        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.httpBody = body
        URLSession.shared.dataTask(with: request).resume()
    }

    private func formatDate(_ date: Date) -> String {
        let formatter = DateFormatter()
        formatter.dateFormat = "yyyy-MM-dd"
        return formatter.string(from: date)
    }

    private func formatTime(_ date: Date) -> String {
        let formatter = DateFormatter()
        formatter.dateFormat = "HH:mm:ss"
        return formatter.string(from: date)
    }
}
