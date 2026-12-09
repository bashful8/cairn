import Cairn
import Foundation

let env = ProcessInfo.processInfo.environment
let cairn = Cairn(url: URL(string: env["CAIRN_URL"]!)!, key: env["CAIRN_KEY"]!)
for total in [10, 20, 30] {
    try await cairn.track("sales.order.placed", fields: ["app_version": "swift", "payload": ["total": total]])
}
let report = await cairn.flush()
print("swift: delivered=\(report.delivered) rejected=\(report.rejected.count) dropped=\(report.dropped)")
exit(report.delivered == 3 ? 0 : 1)
