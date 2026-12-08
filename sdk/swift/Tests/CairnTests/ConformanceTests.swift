import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif
import XCTest
@testable import Cairn

private final class Server: @unchecked Sendable {
    private let lock = NSLock()
    private var responses: [[String: Any]]
    private(set) var requests: [[[String: Any]]] = []

    init(_ responses: [[String: Any]]) { self.responses = responses }

    func handle(_ request: URLRequest) throws -> Response {
        lock.lock()
        defer { lock.unlock() }
        requests.append(try JSONSerialization.jsonObject(with: request.httpBody!) as! [[String: Any]])
        let r: [String: Any] = responses.isEmpty ? ["status": 202] : responses.removeFirst()
        let status = r["status"] as! Int
        if status == 0 { throw URLError(.notConnectedToInternet) }
        let body = try JSONSerialization.data(withJSONObject: ["rejected": r["rejected"] ?? []])
        return Response(status: status, body: body, retryAfter: r["retryAfter"] as? Int ?? 0)
    }
}

// Verifies: R-SDK-01
final class ConformanceTests: XCTestCase {
    func testSharedCases() async throws {
        let file = URL(fileURLWithPath: #filePath)
            .appendingPathComponent("../../../../conformance/cases.json").standardized
        let cases = try JSONSerialization.jsonObject(with: Data(contentsOf: file)) as! [[String: Any]]
        XCTAssertFalse(cases.isEmpty)
        for c in cases {
            let name = c["name"] as! String
            let server = Server(c["responses"] as! [[String: Any]])
            let client = Cairn(
                url: URL(string: "http://x")!, key: "k",
                batchSize: c["batchSize"] as! Int, maxRetries: c["maxRetries"] as? Int ?? 5,
                transport: { try server.handle($0) }, sleep: { _ in })
            var ids: Set<String> = []
            let pad = String(repeating: "x", count: c["padBytes"] as? Int ?? 0)
            for _ in 0..<(c["events"] as! Int) {
                ids.insert(try await client.track("a.b.c", fields: ["payload": ["pad": pad]]))
            }
            let report = await client.flush()
            let expect = c["expect"] as! [String: Any]
            XCTAssertEqual(server.requests.map(\.count), expect["requests"] as! [Int], name)
            XCTAssertEqual(
                [report.delivered, report.rejected.count, report.dropped, report.pending],
                ["delivered", "rejected", "dropped", "pending"].map { expect[$0] as! Int }, name)
            for event in server.requests.flatMap({ $0 }) {
                let id = event["event_id"] as! String
                XCTAssertTrue(ids.contains(id), name)
                XCTAssertEqual(Array(id)[14], "7", name)
                XCTAssertNotNil(event["occurred_at"], name)
                XCTAssertNotNil(event["sent_at"], name)
            }
        }
    }
}
