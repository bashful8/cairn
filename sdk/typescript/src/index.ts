export type Options = {
  url: string;
  key: string;
  batchSize?: number;
  maxRetries?: number;
  /** Delegated token minted by your backend (public keys only). */
  delegated?: () => string | undefined;
  fetch?: typeof fetch;
  sleep?: (ms: number) => Promise<void>;
};

export type Fields = {
  payload?: Record<string, unknown>;
  context?: Record<string, unknown>;
  actor_id?: string;
  anonymous_id?: string;
  device_id?: string;
  session_id?: string;
  tenant_id?: string;
  trace_id?: string;
  causation_id?: string;
  app_version?: string;
  schema_version?: number;
};

export type Rejection = { event_id: string; code: string; message: string };
export type Report = { delivered: number; rejected: Rejection[]; dropped: number; pending: number };

type Queued = Fields & { code: string; event_id: string; occurred_at: string };

const MAX_EVENTS = 500;
const MAX_BYTES = 1 << 20;
const RETRY = new Set([0, 429, 500, 502, 503, 504]);

export function uuidv7(now: number = Date.now()): string {
  const b = crypto.getRandomValues(new Uint8Array(16));
  for (let i = 0; i < 6; i++) b[i] = Math.floor(now / 2 ** (8 * (5 - i))) % 256;
  b[6] = (b[6]! & 0x0f) | 0x70;
  b[8] = (b[8]! & 0x3f) | 0x80;
  const h = Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

/** The queue lives in memory: events not flushed when the process ends are lost. */
export class Cairn {
  private queue: Queued[] = [];
  private running: Promise<Report> | undefined;
  private readonly o: Options;

  constructor(options: Options) {
    this.o = options;
  }

  track(code: string, fields: Fields = {}): string {
    const now = Date.now();
    const event_id = uuidv7(now);
    this.queue.push({ ...fields, code, event_id, occurred_at: new Date(now).toISOString() });
    return event_id;
  }

  /** Sends the queue. Concurrent calls share one run. */
  flush(): Promise<Report> {
    this.running ??= this.drain().finally(() => (this.running = undefined));
    return this.running;
  }

  private nextBatch(): { size: number; body: string } {
    const limit = Math.min(this.o.batchSize ?? MAX_EVENTS, MAX_EVENTS);
    const sent_at = new Date().toISOString();
    const encoder = new TextEncoder();
    const items: string[] = [];
    let bytes = 2;
    for (const event of this.queue.slice(0, limit)) {
      const item = JSON.stringify({ ...event, sent_at });
      bytes += encoder.encode(item).length + 1;
      if (items.length > 0 && bytes > MAX_BYTES) break;
      items.push(item);
    }
    return { size: items.length, body: `[${items.join(",")}]` };
  }

  private async drain(): Promise<Report> {
    const report: Report = { delivered: 0, rejected: [], dropped: 0, pending: 0 };
    const send = this.o.fetch ?? fetch;
    const sleep = this.o.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
    let attempt = 0;
    while (this.queue.length > 0) {
      const { size, body } = this.nextBatch();
      const headers: Record<string, string> = {
        authorization: `Bearer ${this.o.key}`,
        "content-type": "application/json",
      };
      const token = this.o.delegated?.();
      if (token) headers["x-cairn-delegated"] = token;

      let status = 0;
      let retryAfter = 0;
      let rejected: { index: number; code: string; message: string }[] = [];
      try {
        const res = await send(`${this.o.url}/v1/events`, { method: "POST", headers, body });
        status = res.status;
        retryAfter = Number(res.headers.get("retry-after")) || 0;
        if (status === 202) rejected = ((await res.json()) as { rejected?: typeof rejected }).rejected ?? [];
      } catch {
        status = 0; // network error or unreadable acknowledgement: retrying is safe, ids are stable
      }

      if (RETRY.has(status)) {
        if (attempt >= (this.o.maxRetries ?? 5)) break;
        await sleep(retryAfter > 0 ? retryAfter * 1000 : Math.min(200 * 2 ** attempt, 10_000));
        attempt++;
        continue;
      }
      attempt = 0;
      const batch = this.queue.splice(0, size);
      if (status !== 202) {
        report.dropped += size;
        continue;
      }
      for (const r of rejected) {
        report.rejected.push({ event_id: batch[r.index]!.event_id, code: r.code, message: r.message });
      }
      report.delivered += size - rejected.length;
    }
    report.pending = this.queue.length;
    return report;
  }
}
