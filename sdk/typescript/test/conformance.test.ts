// Verifies: R-SDK-01
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { Cairn } from "../src/index.ts";

const cases = JSON.parse(readFileSync(new URL("../../conformance/cases.json", import.meta.url), "utf8"));

for (const c of cases) {
  test(c.name, async () => {
    const requests: any[][] = [];
    const responses = [...c.responses];
    const client = new Cairn({
      url: "http://x",
      key: "k",
      batchSize: c.batchSize,
      maxRetries: c.maxRetries,
      sleep: async () => {},
      fetch: async (_url, init) => {
        requests.push(JSON.parse(String(init!.body)));
        const r = responses.shift() ?? { status: 202 };
        if (r.status === 0) throw new Error("network");
        return new Response(JSON.stringify({ rejected: r.rejected ?? [] }), { status: r.status });
      },
    });
    const ids = Array.from({ length: c.events }, () =>
      client.track("a.b.c", { payload: { pad: "x".repeat(c.padBytes ?? 0) } }),
    );
    const report = await client.flush();
    assert.deepEqual(
      {
        requests: requests.map((r) => r.length),
        delivered: report.delivered,
        rejected: report.rejected.length,
        dropped: report.dropped,
        pending: report.pending,
      },
      c.expect,
    );
    for (const event of requests.flat()) {
      assert.ok(ids.includes(event.event_id), "ids are stable across retries");
      assert.equal(event.event_id[14], "7");
      assert.ok(event.occurred_at && event.sent_at);
    }
  });
}
