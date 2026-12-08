import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif

public struct Response: Sendable {
    public var status: Int
    public var body: Data
    public var retryAfter: Int
    public init(status: Int, body: Data = Data(), retryAfter: Int = 0) {
        self.status = status
        self.body = body
        self.retryAfter = retryAfter
    }
}

public struct Rejection: Sendable {
    public let eventID: String
    public let code: String
    public let message: String
}

public struct Report: Sendable {
    public var delivered = 0
    public var dropped = 0
    public var pending = 0
    public var rejected: [Rejection] = []
}

/// Sends one batch. Throwing means a network error.
public typealias Transport = @Sendable (URLRequest) async throws -> Response

public func uuidv7(now: Date = Date()) -> String {
    var bytes = (0..<16).map { _ in UInt8.random(in: .min ... .max) }
    let millis = UInt64(now.timeIntervalSince1970 * 1000)
    for i in 0..<6 { bytes[i] = UInt8(truncatingIfNeeded: millis >> (8 * (5 - i))) }
    bytes[6] = (bytes[6] & 0x0f) | 0x70
    bytes[8] = (bytes[8] & 0x3f) | 0x80
    var out = ""
    for (i, byte) in bytes.enumerated() {
        if [4, 6, 8, 10].contains(i) { out += "-" }
        out += (byte < 16 ? "0" : "") + String(byte, radix: 16)
    }
    return out
}

public let urlSessionTransport: Transport = { request in
    let (data, response) = try await URLSession.shared.data(for: request)
    let http = response as! HTTPURLResponse
    let retryAfter = Int(http.value(forHTTPHeaderField: "Retry-After") ?? "") ?? 0
    return Response(status: http.statusCode, body: data, retryAfter: retryAfter)
}

private let maxEvents = 500
private let maxBytes = 1 << 20
private let retryable: Set<Int> = [0, 429, 500, 502, 503, 504]

private func iso(_ date: Date) -> String {
    let formatter = ISO8601DateFormatter()
    formatter.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
    return formatter.string(from: date)
}

/// The queue lives in memory: events not flushed when the process ends are lost.
public actor Cairn {
    private struct Event {
        let id: String
        let json: Data
    }

    private let url: URL
    private let key: String
    private let batchSize: Int
    private let maxRetries: Int
    private let delegated: @Sendable () -> String?
    private let transport: Transport
    private let sleep: @Sendable (UInt64) async -> Void
    private var queue: [Event] = []
    private var running: Task<Report, Never>?

    public init(
        url: URL,
        key: String,
        batchSize: Int = 500,
        maxRetries: Int = 5,
        delegated: @escaping @Sendable () -> String? = { nil },
        transport: @escaping Transport = urlSessionTransport,
        sleep: @escaping @Sendable (UInt64) async -> Void = { try? await Task.sleep(nanoseconds: $0 * 1_000_000) }
    ) {
        self.url = url.appendingPathComponent("v1/events")
        self.key = key
        self.batchSize = max(1, min(batchSize, maxEvents))
        self.maxRetries = maxRetries
        self.delegated = delegated
        self.transport = transport
        self.sleep = sleep
    }

    /// `fields` are the optional envelope fields: payload, actor_id, session_id and so on.
    @discardableResult
    public func track(_ code: String, fields: [String: Any] = [:]) throws -> String {
        let now = Date()
        let id = uuidv7(now: now)
        var event = fields
        event["code"] = code
        event["event_id"] = id
        event["occurred_at"] = iso(now)
        guard JSONSerialization.isValidJSONObject(event) else {
            throw CocoaError(.propertyListWriteInvalid)
        }
        queue.append(Event(id: id, json: try JSONSerialization.data(withJSONObject: event)))
        return id
    }

    /// Sends the queue. Concurrent calls share one run.
    public func flush() async -> Report {
        if let running { return await running.value }
        let task = Task { await drain() }
        running = task
        let report = await task.value
        running = nil
        return report
    }

    private func nextBatch() -> (ids: [String], body: Data) {
        // Splice sent_at into each already encoded object.
        let suffix = Data(",\"sent_at\":\"\(iso(Date()))\"}".utf8)
        var ids: [String] = []
        var body = Data("[".utf8)
        for event in queue.prefix(batchSize) {
            let item = event.json.dropLast() + suffix
            if !ids.isEmpty && body.count + item.count + 2 > maxBytes { break }
            if !ids.isEmpty { body.append(contentsOf: ",".utf8) }
            body.append(item)
            ids.append(event.id)
        }
        body.append(contentsOf: "]".utf8)
        return (ids, body)
    }

    private func drain() async -> Report {
        var report = Report()
        var attempt = 0
        while !queue.isEmpty {
            let batch = nextBatch()
            var request = URLRequest(url: url)
            request.httpMethod = "POST"
            request.httpBody = batch.body
            request.setValue("Bearer \(key)", forHTTPHeaderField: "Authorization")
            request.setValue("application/json", forHTTPHeaderField: "Content-Type")
            if let token = delegated() { request.setValue(token, forHTTPHeaderField: "X-Cairn-Delegated") }

            var response = Response(status: 0)
            var rejected: [[String: Any]] = []
            do {
                response = try await transport(request)
                if response.status == 202 {
                    let ack = try JSONSerialization.jsonObject(with: response.body) as? [String: Any]
                    rejected = ack?["rejected"] as? [[String: Any]] ?? []
                }
            } catch {
                response = Response(status: 0) // retrying is safe: ids are stable
            }

            if retryable.contains(response.status) {
                if attempt >= maxRetries { break }
                let backoff = min(200 << min(attempt, 6), 10_000)
                await sleep(UInt64(response.retryAfter > 0 ? response.retryAfter * 1000 : backoff))
                attempt += 1
                continue
            }
            attempt = 0
            queue.removeFirst(batch.ids.count)
            if response.status != 202 {
                report.dropped += batch.ids.count
                continue
            }
            for r in rejected {
                guard let index = r["index"] as? Int, batch.ids.indices.contains(index) else { continue }
                report.rejected.append(Rejection(
                    eventID: batch.ids[index], code: r["code"] as? String ?? "", message: r["message"] as? String ?? ""))
            }
            report.delivered += batch.ids.count - rejected.count
        }
        report.pending = queue.count
        return report
    }
}
