package dev.cairn

import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

// Verifies: R-SDK-01
class ConformanceTest {
    private fun Map<*, *>.int(key: String, default: Int = 0) = (this[key] as Double?)?.toInt() ?: default

    @Test
    fun sharedCases() {
        val cases = Json.decode(File(System.getProperty("cases")).readText()) as List<*>
        assertTrue(cases.isNotEmpty())
        for (case in cases.map { it as Map<*, *> }) {
            val name = case["name"] as String
            val responses = ArrayDeque((case["responses"] as List<*>).map { it as Map<*, *> })
            val requests = mutableListOf<List<Map<*, *>>>()
            val client = Cairn(
                "http://x", "k",
                batchSize = case.int("batchSize"),
                maxRetries = case.int("maxRetries", 5),
                sleep = {},
                transport = { _, _, body ->
                    requests.add((Json.decode(body.decodeToString()) as List<*>).map { it as Map<*, *> })
                    val r = responses.removeFirstOrNull() ?: mapOf("status" to 202.0)
                    check(r.int("status") != 0) { "network" }
                    Response(r.int("status"), Json.encode(mapOf("rejected" to (r["rejected"] ?: emptyList<Any>()))), r.int("retryAfter"))
                },
            )
            val ids = List(case.int("events")) {
                client.track("a.b.c", mapOf("payload" to mapOf("pad" to "x".repeat(case.int("padBytes")))))
            }.toSet()
            val report = client.flush()
            val expect = case["expect"] as Map<*, *>
            assertEquals((expect["requests"] as List<*>).map { (it as Double).toInt() }, requests.map { it.size }, name)
            assertEquals(
                listOf(expect.int("delivered"), expect.int("rejected"), expect.int("dropped"), expect.int("pending")),
                listOf(report.delivered, report.rejected.size, report.dropped, report.pending),
                name,
            )
            for (event in requests.flatten()) {
                assertTrue(event["event_id"] in ids, name)
                assertEquals('7', (event["event_id"] as String)[14], name)
                assertTrue(event["occurred_at"] != null && event["sent_at"] != null, name)
            }
        }
    }
}
