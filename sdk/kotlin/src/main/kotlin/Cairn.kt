package dev.cairn

import java.net.HttpURLConnection
import java.net.URI
import java.security.SecureRandom
import java.time.Instant
import java.util.UUID

data class Response(val status: Int, val body: String = "", val retryAfter: Int = 0)

/** Sends one batch. Throwing means a network error. */
fun interface Transport {
    fun send(url: String, headers: Map<String, String>, body: ByteArray): Response
}

data class Rejection(val eventId: String, val code: String, val message: String)

data class Report(var delivered: Int = 0, var dropped: Int = 0, var pending: Int = 0, val rejected: MutableList<Rejection> = mutableListOf())

private const val MAX_EVENTS = 500
private const val MAX_BYTES = 1 shl 20
private val RETRY = setOf(0, 429, 500, 502, 503, 504)
private val random = SecureRandom()

fun uuidv7(now: Long = System.currentTimeMillis()): String {
    val high = (now shl 16) or 0x7000L or (random.nextLong() and 0x0fff)
    val low = (random.nextLong() and 0x3fffffffffffffffL) or Long.MIN_VALUE
    return UUID(high, low).toString()
}

val httpTransport = Transport { url, headers, body ->
    val c = URI(url).toURL().openConnection() as HttpURLConnection
    try {
        c.requestMethod = "POST"
        c.connectTimeout = 10_000
        c.readTimeout = 10_000
        c.doOutput = true
        headers.forEach(c::setRequestProperty)
        c.outputStream.use { it.write(body) }
        val status = c.responseCode
        val text = (if (status < 400) c.inputStream else c.errorStream)?.use { it.readBytes().decodeToString() } ?: ""
        Response(status, text, c.getHeaderField("Retry-After")?.toIntOrNull() ?: 0)
    } finally {
        c.disconnect()
    }
}

/**
 * Blocking client: call [flush] off the main thread. The queue lives in memory,
 * so events not flushed when the process ends are lost.
 */
class Cairn(
    private val url: String,
    private val key: String,
    private val batchSize: Int = MAX_EVENTS,
    private val maxRetries: Int = 5,
    private val delegated: () -> String? = { null },
    private val transport: Transport = httpTransport,
    private val sleep: (Long) -> Unit = Thread::sleep,
) {
    private val queue = ArrayDeque<Map<String, Any?>>()
    private val flushing = Any()

    /** [fields] are the optional envelope fields: payload, actor_id, session_id and so on. */
    fun track(code: String, fields: Map<String, Any?> = emptyMap()): String {
        val now = System.currentTimeMillis()
        val id = uuidv7(now)
        val event = fields + mapOf("code" to code, "event_id" to id, "occurred_at" to Instant.ofEpochMilli(now).toString())
        synchronized(queue) { queue.addLast(event) }
        return id
    }

    private fun nextBatch(): Pair<List<Map<String, Any?>>, ByteArray> {
        val sentAt = Instant.now().toString()
        val head = synchronized(queue) { queue.take(minOf(batchSize, MAX_EVENTS)) }
        val items = ArrayList<String>()
        var bytes = 2
        for (event in head) {
            val item = Json.encode(event + ("sent_at" to sentAt))
            bytes += item.encodeToByteArray().size + 1
            if (items.isNotEmpty() && bytes > MAX_BYTES) break
            items.add(item)
        }
        return head.take(items.size) to items.joinToString(",", "[", "]").encodeToByteArray()
    }

    fun flush(): Report = synchronized(flushing) {
        val report = Report()
        var attempt = 0
        while (synchronized(queue) { queue.isNotEmpty() }) {
            val (batch, body) = nextBatch()
            val headers = mutableMapOf("Authorization" to "Bearer $key", "Content-Type" to "application/json")
            delegated()?.let { headers["X-Cairn-Delegated"] = it }

            var rejected: List<Map<*, *>> = emptyList()
            var response = Response(0)
            try {
                response = transport.send("$url/v1/events", headers, body)
                if (response.status == 202) {
                    val ack = Json.decode(response.body) as Map<*, *>
                    rejected = (ack["rejected"] as? List<*>).orEmpty().map { it as Map<*, *> }
                }
            } catch (e: Exception) {
                response = Response(0) // retrying is safe: ids are stable
            }

            if (response.status in RETRY) {
                if (attempt >= maxRetries) break
                sleep(if (response.retryAfter > 0) response.retryAfter * 1000L else minOf(200L shl attempt, 10_000L))
                attempt++
                continue
            }
            attempt = 0
            synchronized(queue) { repeat(batch.size) { queue.removeFirst() } }
            if (response.status != 202) {
                report.dropped += batch.size
                continue
            }
            for (r in rejected) {
                val id = batch[(r["index"] as Double).toInt()]["event_id"] as String
                report.rejected.add(Rejection(id, r["code"] as String, r["message"] as String))
            }
            report.delivered += batch.size - rejected.size
        }
        report.pending = synchronized(queue) { queue.size }
        report
    }
}
