import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Aptos, AptosConfig, Network } from "@aptos-labs/ts-sdk";
import { AptosClient } from "@streamd/aptos";
import { MemoryAdapter, StreamdClient, parseAlert, parseEvent, serializeAlert, verifyWebhook, StreamdError, StreamdNetworkError } from "@streamd/core";
import type { EventAdapter, StreamdEvent } from "@streamd/core";
import { advance, alertBody, runAlert, runBacktest } from "../src/alert.js";
import type { AlertIO, BacktestClient, BacktestIO } from "../src/alert.js";
import { parseRules } from "../src/alert-rules.js";
import { band } from "../src/anomaly.js";
import type { AlertOptions } from "../src/args.js";

const TYPE = "0x1::transaction_fee::FeeStatement";
const MINUTE = 60_000_000n;
/** A minute boundary, so window starts are easy to read. */
const T0 = 29_386_000n * MINUTE;

function ev(version: number, timestamp: bigint | undefined, amount: unknown = "1"): StreamdEvent {
  return {
    type: TYPE,
    data: { amount },
    version: BigInt(version),
    sequenceNumber: 0n,
    eventIndex: 0,
    ...(timestamp !== undefined && { timestamp }),
  };
}

interface Alert {
  id: string;
  rule: string;
  windowStart: string;
  windowEnd: string;
  threshold: Record<string, unknown>;
  value: string;
  anomaly?: Record<string, string>;
  event: { version: string };
}

interface Received {
  body: Alert;
  raw: string;
  headers: Headers;
}

let server: ReturnType<typeof Bun.serve>;
let handler: (n: number) => Response;
let received: Received[];
let dir: string;

beforeEach(() => {
  received = [];
  handler = () => new Response("ok");
  server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch: async (req) => {
      const raw = await req.text();
      received.push({ body: JSON.parse(raw) as Alert, raw, headers: req.headers });
      return handler(received.length);
    },
  });
  dir = mkdtempSync(join(tmpdir(), "streamd-alert-"));
});

afterEach(() => {
  server.stop(true);
  rmSync(dir, { recursive: true, force: true });
});

const cursorFile = () => join(dir, "cursor");
const state = () => JSON.parse(readFileSync(cursorFile(), "utf8")) as Record<string, { cursor: string; window?: Record<string, unknown> }>;

const options = (extra: Partial<AlertOptions> = {}): AlertOptions => ({
  network: "mainnet",
  rules: "rules.json",
  to: `http://127.0.0.1:${server.port}/hook`,
  cursorFile: cursorFile(),
  retries: 3,
  timeout: 2000,
  headers: {},
  pollInterval: 1,
  fromVersion: 0n,
  ...extra,
});

const rule = (name: string, threshold: unknown, extra: Record<string, unknown> = {}) => ({
  name,
  descriptor: { eventType: TYPE },
  window: "1m",
  threshold,
  ...extra,
});
const rules = (...list: unknown[]) => parseRules(JSON.stringify({ rules: list }), "rules.json");

async function until(condition: () => boolean, ms = 3000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await new Promise((r) => setTimeout(r, 2));
  }
}

function start(adapter: MemoryAdapter, list: ReturnType<typeof rules>, extra: Partial<AlertOptions> = {}, client: AlertIO["client"] = new StreamdClient({ adapter })) {
  const controller = new AbortController();
  const errors: string[] = [];
  const io: AlertIO = {
    client,
    error: (m) => void errors.push(m),
    signal: controller.signal,
    retryDelay: 1,
  };
  const run = runAlert(options(extra), list, io);
  const stop = async () => {
    controller.abort();
    return run;
  };
  return { run, stop, errors };
}

/** Runs until the cursor file holds `rule` at `version`'s page, then stops. */
async function runTo(adapter: MemoryAdapter, list: ReturnType<typeof rules>, done: () => boolean, extra: Partial<AlertOptions> = {}) {
  const h = start(adapter, list, extra);
  await until(done);
  expect(await h.stop()).toBe(0);
  return h;
}

const caughtUp = (name: string, value: string) => () =>
  existsSync(cursorFile()) && state()[name]?.window?.value === value;
const versions = () => received.map((r) => r.body.event.version);

describe("runAlert thresholds", () => {
  it("fires a count rule once per window, at the crossing event", async () => {
    const adapter = new MemoryAdapter([
      ev(1, T0 + 1n),
      ev(2, T0 + 2n),
      ev(3, T0 + 3n),
      ev(4, T0 + 4n),
      ev(5, T0 + MINUTE),
      ev(6, T0 + MINUTE + 5n),
      ev(7, T0 + 3n * MINUTE),
    ]);
    await runTo(adapter, rules(rule("burst", { count: 2 })), caughtUp("burst", "1"));
    expect(versions()).toEqual(["2", "6"]);
    expect(received.map((r) => r.body.windowStart)).toEqual([`${T0}`, `${T0 + MINUTE}`]);
    expect(received.map((r) => r.body.value)).toEqual(["2", "2"]);
    expect(state().burst!.window).toEqual({ start: `${T0 + 3n * MINUTE}`, value: "1", fired: false });
  });

  it("sends nothing below the threshold", async () => {
    const adapter = new MemoryAdapter([ev(1, T0), ev(2, T0 + MINUTE), ev(3, T0 + 2n * MINUTE)]);
    await runTo(adapter, rules(rule("burst", { count: 2 })), () => existsSync(cursorFile()) && state().burst!.window?.start === `${T0 + 2n * MINUTE}`);
    expect(received).toHaveLength(0);
  });

  it("sums at full precision past 2^64, and each rule on one descriptor alerts", async () => {
    const max = "18446744073709551615";
    const adapter = new MemoryAdapter([ev(1, T0, max), ev(2, T0 + 1n, max), ev(3, T0 + 2n, max)]);
    const list = rules(
      rule("exact", { sum: "amount", gte: "36893488147419103230" }),
      rule("above", { sum: "amount", gte: "36893488147419103231" }),
      rule("count", { count: 1 }),
    );
    await runTo(adapter, list, () => received.length === 3 && caughtUp("exact", "55340232221128654845")());
    const by = (name: string) => received.find((r) => r.body.rule === name)!.body;
    expect(by("exact")).toMatchObject({ value: "36893488147419103230", event: { version: "2" } });
    expect(by("above")).toMatchObject({ value: "55340232221128654845", event: { version: "3" } });
    expect(by("count")).toMatchObject({ value: "1", event: { version: "1" } });
  });

  it("counts only what the rule's where matches", async () => {
    const adapter = new MemoryAdapter([ev(1, T0, "5"), ev(2, T0 + 1n, "50"), ev(3, T0 + 2n, "60")]);
    await runTo(adapter, rules(rule("big", { count: 2 }, { where: ["amount>=10"] })), () => received.length === 1);
    expect(versions()).toEqual(["3"]);
  });

  it("reports and skips an event whose summed field is not an integer", async () => {
    const adapter = new MemoryAdapter([ev(1, T0, "7"), ev(2, T0 + 1n, "abc"), ev(3, T0 + 2n, "3")]);
    const h = await runTo(adapter, rules(rule("total", { sum: "amount", gte: "10" })), () => received.length === 1);
    expect(received[0]!.body).toMatchObject({ value: "10", event: { version: "3" } });
    expect(h.errors).toEqual(['streamd: rule "total": sum: field "amount" is not an integer; skipping the event at version 2']);
  });

  it("stops with exit 1 on an event with no timestamp", async () => {
    const h = start(new MemoryAdapter([ev(1, T0), ev(2, undefined)]), rules(rule("burst", { count: 5 })));
    expect(await h.run).toBe(1);
    expect(h.errors).toEqual(['streamd: rule "burst": the event at version 2 has no timestamp, so no window can be placed']);
    expect(existsSync(cursorFile())).toBe(false);
  });
});

describe("runAlert delivery", () => {
  it("POSTs the alert as signed JSON", async () => {
    const adapter = new MemoryAdapter([ev(1, T0 + 7n, "4")]);
    await runTo(adapter, rules(rule("one", { sum: "amount", gte: "4" })), () => existsSync(cursorFile()), { secret: "key" });
    const [{ raw, headers, body }] = received as [Received];
    expect(headers.get("content-type")).toBe("application/json");
    expect(await verifyWebhook(raw, headers.get("x-streamd-signature"), "key")).toBe(true);
    expect(await verifyWebhook(raw, headers.get("x-streamd-signature"), "other")).toBe(false);
    expect(body).toEqual({
      id: `one:${T0}`,
      rule: "one",
      windowStart: `${T0}`,
      windowEnd: `${T0 + MINUTE}`,
      threshold: { sum: "amount", gte: "4" },
      value: "4",
      event: { type: TYPE, data: { amount: "4" }, version: "1", sequenceNumber: "0", eventIndex: 0, timestamp: `${T0 + 7n}` } as never,
    });
  });

  it("retries a 500, and waits out a 429's Retry-After", async () => {
    handler = (n) =>
      n === 1 ? new Response("", { status: 500 }) : n === 2 ? new Response("", { status: 429, headers: { "retry-after": "1" } }) : new Response("ok");
    const adapter = new MemoryAdapter([ev(1, T0)]);
    const began = Date.now();
    const h = await runTo(adapter, rules(rule("one", { count: 1 })), () => existsSync(cursorFile()));
    expect(received).toHaveLength(3);
    expect(new Set(received.map((r) => r.raw)).size).toBe(1);
    expect(Date.now() - began).toBeGreaterThanOrEqual(1000);
    expect(h.errors[1]).toBe("streamd: delivery failed (attempt 2/4): HTTP 429; retrying in 1000ms");
  });

  it("exits 1 on a refused delivery, keeping the cursor before that page, and redelivers on the next run", async () => {
    const adapter = new MemoryAdapter([ev(1, T0), ev(2, T0 + 1n), ev(3, T0 + 2n), ev(4, T0 + 3n)]);
    const list = rules(rule("burst", { count: 2 }));
    handler = () => new Response("", { status: 400 });
    const failed = start(adapter, list);
    expect(await failed.run).toBe(1);
    expect(failed.errors).toEqual([
      "streamd: delivery failed: HTTP 400",
      `streamd: rule "burst": the alert for the window at ${T0} was not delivered`,
    ]);
    expect(existsSync(cursorFile())).toBe(false);

    handler = () => new Response("ok");
    await runTo(adapter, list, caughtUp("burst", "4"));
    expect(versions()).toEqual(["2", "2"]);
    expect(received[0]!.raw).toBe(received[1]!.raw);
  });
});

describe("runAlert cursor file", () => {
  it("resumes an open window across a restart, alerting once at the crossing event", async () => {
    const adapter = new MemoryAdapter([ev(1, T0), ev(2, T0 + 1n)]);
    const list = rules(rule("burst", { count: 3 }), rule("total", { sum: "amount", gte: "4" }));
    await runTo(adapter, list, () => caughtUp("burst", "2")() && caughtUp("total", "2")());
    expect(received).toHaveLength(0);
    const saved = state();
    expect(saved.burst!.window).toEqual({ start: `${T0}`, value: "2", fired: false });

    adapter.push(ev(3, T0 + 2n), ev(4, T0 + 3n), ev(5, T0 + 4n));
    await runTo(adapter, list, () => caughtUp("burst", "5")() && caughtUp("total", "5")());
    expect(received.map((r) => [r.body.rule, r.body.event.version])).toEqual([
      ["burst", "3"],
      ["total", "4"],
    ]);

    // A third run over nothing new sends nothing again.
    adapter.push(ev(6, T0 + MINUTE));
    await runTo(adapter, list, () => state().burst!.window?.start === `${T0 + MINUTE}` && state().total!.window?.start === `${T0 + MINUTE}`);
    expect(received).toHaveLength(2);
  });

  it("refuses a saved entry whose rule changed, and keeps entries of rules not in the file", async () => {
    const adapter = new MemoryAdapter([ev(1, T0)]);
    await runTo(adapter, rules(rule("burst", { count: 3 }), rule("gone", { count: 3 })), caughtUp("gone", "1"));
    const h = start(adapter, rules(rule("burst", { count: 4 })));
    expect(await h.run).toBe(1);
    expect(h.errors).toEqual([
      `streamd: cannot read cursor file: rule "burst" changed since its position was saved; remove its entry from ${cursorFile()} or use another --cursor-file`,
    ]);

    adapter.push(ev(2, T0 + 1n));
    await runTo(adapter, rules(rule("burst", { count: 3 })), caughtUp("burst", "2"));
    expect(state().gone!.window).toEqual({ start: `${T0}`, value: "1", fired: false });
  });

  it("exits 1 when the cursor file cannot be read", async () => {
    for (const text of ["not json", "[1]", '{"burst":{"cursor":""}}', '{"burst":{"rule":"x","cursor":"c","window":{"start":"1"}}}']) {
      writeFileSync(cursorFile(), text);
      const h = start(new MemoryAdapter([]), rules(rule("burst", { count: 3 })));
      expect(await h.run).toBe(1);
      expect(h.errors[0]).toStartWith("streamd: cannot read cursor file: ");
    }
    expect(received).toHaveLength(0);
  });
});

describe("runAlert window and cursor pairing", () => {
  interface FakeSub {
    cursor: string | undefined;
    active: boolean;
    handler: (events: StreamdEvent[]) => Promise<void>;
    unsubscribe(): void;
  }

  it("saves a page's window only once the cursor has moved past that page", async () => {
    const [burst] = rules(rule("burst", { count: 9 }));
    writeFileSync(
      cursorFile(),
      JSON.stringify({ burst: { rule: burst!.fingerprint, cursor: "c1", window: { start: `${T0}`, value: "1", fired: false } } }),
    );
    const subs: FakeSub[] = [];
    const client = {
      onBatch: (_d: unknown, handler: FakeSub["handler"], opts: { cursor?: string }) => {
        const sub: FakeSub = { cursor: opts.cursor, active: true, handler, unsubscribe: () => void (sub.active = false) };
        subs.push(sub);
        return sub;
      },
    };
    const controller = new AbortController();
    const run = runAlert(options(), [burst!], { client: client as never, error: () => {}, signal: controller.signal });
    expect(subs[0]!.cursor).toBe("c1");

    // As the poller does: the handler settles, the cursor moves, then the handler's timer runs.
    await subs[0]!.handler([ev(2, T0 + 1n), ev(3, T0 + 2n)]);
    subs[0]!.cursor = "c2";
    await new Promise((r) => setTimeout(r, 5));
    expect(state().burst).toMatchObject({ cursor: "c2", window: { value: "3" } });

    // A page whose handler returned before the cursor moved past it is not saved,
    // even when the timer runs or the command stops first.
    await subs[0]!.handler([ev(4, T0 + 3n)]);
    await new Promise((r) => setTimeout(r, 5));
    expect(state().burst).toMatchObject({ cursor: "c2", window: { value: "3" } });
    controller.abort();
    expect(await run).toBe(0);
    expect(state().burst).toMatchObject({ cursor: "c2", window: { value: "3" } });
  });

  it("saves a rule named __proto__ like any other", async () => {
    await runTo(new MemoryAdapter([ev(1, T0)]), rules(rule("__proto__", { count: 5 })), () => existsSync(cursorFile()));
    expect(Object.hasOwn(state(), "__proto__")).toBe(true);
  });
});

describe("runAlert anomaly thresholds", () => {
  const at = (minute: number, n: number, first: number) =>
    Array.from({ length: n }, (_, i) => ev(first + i, T0 + BigInt(minute) * MINUTE + BigInt(i)));
  // Minute 0 is the partial first window; minutes 1 to 3 hold 1, 2 and 3 events, minute 4 holds 4.
  const history = () => [...at(0, 1, 1), ...at(1, 1, 2), ...at(2, 2, 3), ...at(3, 3, 5)];
  const anomaly = (name: string, fields: Record<string, unknown>) =>
    rule(name, { anomaly: { metric: "count", k: 1, baseline: 3, minBaseline: 3, ...fields } });

  it("fires above at the crossing event, after a full baseline, excluding the partial first window", async () => {
    const adapter = new MemoryAdapter([...history(), ...at(4, 4, 8), ...at(5, 1, 12)]);
    const list = rules(
      anomaly("spike", {}),
      anomaly("low", { direction: "below" }),
      // With the partial first window this baseline would be full, and minute 4 would fire.
      anomaly("late", { baseline: 4, minBaseline: 4 }),
    );
    await runTo(adapter, list, () => existsSync(cursorFile()) && ["spike", "low", "late"].every((n) => state()[n]?.window?.start === `${T0 + 5n * MINUTE}`));
    expect(received).toHaveLength(1);
    expect(received[0]!.body).toEqual({
      id: `spike:${T0 + 4n * MINUTE}`,
      rule: "spike",
      windowStart: `${T0 + 4n * MINUTE}`,
      windowEnd: `${T0 + 5n * MINUTE}`,
      threshold: { anomaly: { metric: "count", k: "1", baseline: "3", minBaseline: "3", direction: "both" } },
      value: "4",
      anomaly: { side: "above", median: "2", mad: "1", low: "0.5174", high: "3.4826", baselineWindows: "3" },
      event: { type: TYPE, data: { amount: "1" }, version: "11", sequenceNumber: "0", eventIndex: 0, timestamp: `${T0 + 4n * MINUTE + 3n}` } as never,
    });
    expect(state().spike!.window).toEqual({ start: `${T0 + 5n * MINUTE}`, value: "1", fired: false, history: ["2", "3", "4"] });
    expect(state().late!.window!.history).toEqual(["1", "2", "3", "4"]);
  });

  it("fires below when a window closes, and counts an empty window as a zero", async () => {
    // Baseline 2, 2, 3 (MAD 0); minute 4 holds 1 event, minute 5 two, minute 6 none.
    const adapter = new MemoryAdapter([
      ...at(0, 1, 1),
      ...at(1, 2, 2),
      ...at(2, 2, 4),
      ...at(3, 3, 6),
      ...at(4, 1, 9),
      ...at(5, 2, 10),
      ...at(7, 1, 12),
    ]);
    await runTo(adapter, rules(anomaly("quiet", { direction: "below" })), () => existsSync(cursorFile()) && state().quiet?.window?.start === `${T0 + 7n * MINUTE}`);
    expect(received.map((r) => [r.body.windowStart, r.body.value, r.body.event.version, r.body.anomaly])).toEqual([
      [`${T0 + 4n * MINUTE}`, "1", "10", { side: "below", median: "2", mad: "0", low: "2", high: "2", baselineWindows: "3" }],
      [`${T0 + 6n * MINUTE}`, "0", "12", { side: "below", median: "2", mad: "1", low: "0.5174", high: "3.4826", baselineWindows: "3" }],
    ]);
    expect(state().quiet!.window!.history).toEqual(["1", "2", "0"]);
  });

  it("sums at full precision", async () => {
    const big = "18446744073709551616";
    const adapter = new MemoryAdapter([ev(1, T0), ev(2, T0 + MINUTE, "1"), ev(3, T0 + 2n * MINUTE, "2"), ev(4, T0 + 3n * MINUTE, "3"), ev(5, T0 + 4n * MINUTE, big)]);
    const list = rules(rule("whale", { anomaly: { metric: "sum", sum: "amount", k: "1", baseline: 3, minBaseline: 3 } }));
    await runTo(adapter, list, () => received.length === 1);
    expect(received[0]!.body).toMatchObject({ value: big, threshold: { anomaly: { metric: "sum", sum: "amount" } }, anomaly: { side: "above", median: "2" } });
  });

  it("resumes the saved baseline across a restart, alerting once, and refuses a changed anomaly", async () => {
    const adapter = new MemoryAdapter(at(0, 1, 1));
    const list = rules(anomaly("spike", {}));
    await runTo(adapter, list, () => existsSync(cursorFile()) && state().spike?.window !== undefined);
    expect(state().spike!.window).toEqual({ start: `${T0}`, value: "1", fired: false, history: [], partial: true });

    adapter.push(...history().slice(1));
    await runTo(adapter, list, () => state().spike?.window?.start === `${T0 + 3n * MINUTE}` && state().spike?.window?.value === "3");
    expect(state().spike!.window).toEqual({ start: `${T0 + 3n * MINUTE}`, value: "3", fired: false, history: ["1", "2"] });
    expect(received).toHaveLength(0);

    adapter.push(...at(4, 4, 8));
    await runTo(adapter, list, () => state().spike?.window?.value === "4");
    adapter.push(...at(5, 1, 12));
    await runTo(adapter, list, () => state().spike?.window?.start === `${T0 + 5n * MINUTE}`);
    expect(versions()).toEqual(["11"]);

    const changed = start(adapter, rules(anomaly("spike", { k: 2 })));
    expect(await changed.run).toBe(1);
    expect(changed.errors[0]).toContain('rule "spike" changed since its position was saved');
  });
});

describe("anomaly cursor entries", () => {
  it("refuses a saved window with a malformed history or partial flag", async () => {
    const [spike] = rules(rule("spike", { anomaly: { metric: "count" } }));
    const window = { start: `${T0}`, value: "1", fired: false };
    for (const extra of [{ history: ["1", 2] }, { history: "1" }, { history: ["1.5"] }, { partial: false }]) {
      writeFileSync(cursorFile(), JSON.stringify({ spike: { rule: spike!.fingerprint, cursor: "c", window: { ...window, ...extra } } }));
      const h = start(new MemoryAdapter([]), [spike!]);
      expect(await h.run).toBe(1);
      expect(h.errors[0]).toBe(`streamd: cannot read cursor file: malformed entry for rule "spike": ${cursorFile()}`);
    }
  });
});

describe("advance with an anomaly rule", () => {
  const entryOf = (fields: Record<string, unknown>) => {
    const [r] = rules(rule("r", { anomaly: { metric: "sum", sum: "amount", k: 1, baseline: 3, minBaseline: 1, ...fields } }));
    const fold = Object.assign((n: bigint, e: StreamdEvent) => {
      const amount = (e.data as { amount: string }).amount;
      if (!/^-?\d+$/.test(amount)) throw new Error("not an integer");
      return n + BigInt(amount);
    }, { initial: 0n });
    return { rule: r!, fold: fold as never, limit: undefined };
  };
  const open = (history: bigint[], value = 0n) => ({ start: T0, value, fired: false, history });

  it("judges a run of empty windows once, however many were skipped", () => {
    const far = T0 + 1_000_000_000n * MINUTE;
    const { window, fires } = advance(entryOf({ direction: "below" }), open([5n, 5n, 5n], 5n), ev(1, far, "1"));
    expect(fires.map((f) => [f.window.start, f.window.value, f.anomaly?.side])).toEqual([[T0 + MINUTE, 0n, "below"]]);
    expect(window).toEqual({ start: far, value: 1n, fired: false, history: [0n, 0n, 0n] });
    const short = advance(entryOf({ direction: "below" }), open([5n, 5n, 5n], 5n), ev(1, T0 + 3n * MINUTE, "1"));
    expect(short.window.history).toEqual([5n, 0n, 0n]);
    expect(short.fires).toHaveLength(1);
  });

  it("judges a run of empty windows where its baseline first reaches minBaseline", () => {
    const entry = entryOf({ direction: "below", baseline: 5, minBaseline: 3 });
    const { fires, window } = advance(entry, open([5n], 5n), ev(1, T0 + 11n * MINUTE, "1"));
    // Closing minute 0 leaves 5, 5; minute 1 is judged against too short a baseline, minute 2 against 5, 5, 0.
    expect(fires.map((f) => [f.window.start, f.anomaly?.baselineWindows])).toEqual([[T0 + 2n * MINUTE, 3]]);
    expect(window.history).toEqual([0n, 0n, 0n, 0n, 0n]);
    // A gap too short to reach it judges nothing.
    expect(advance(entry, open([5n], 5n), ev(1, T0 + 2n * MINUTE, "1")).fires).toEqual([]);
  });

  it("ignores the side its direction leaves out", () => {
    const below = advance(entryOf({ direction: "above" }), open([10n, 10n, 10n], 1n), ev(1, T0 + MINUTE, "1"));
    expect(below.fires).toEqual([]);
    const above = advance(entryOf({ direction: "below" }), open([1n, 1n, 1n]), ev(1, T0 + 1n, "50"));
    expect(above.fires).toEqual([]);
    expect(advance(entryOf({ direction: "above" }), open([1n, 1n, 1n]), ev(1, T0 + 1n, "50")).fires).toHaveLength(1);
  });

  it("formats a negative sum's band in the payload", () => {
    const entry = entryOf({});
    // An open window only fires below once it closes.
    expect(advance(entry, open([-10n, -4n, -6n]), ev(1, T0 + 1n, "-20")).fires).toEqual([]);
    const closer = ev(2, T0 + MINUTE, "0");
    const { fires } = advance(entry, open([-10n, -4n, -6n], -20n), closer);
    const body = JSON.parse(alertBody(entry.rule, fires[0]!, closer)) as Alert;
    expect(body.value).toBe("-20");
    expect(body.anomaly).toEqual({ side: "below", median: "-6", mad: "2", low: "-8.9652", high: "-3.0348", baselineWindows: "3" });
    expect(body).toMatchObject({ windowStart: `${T0}`, event: { version: "2" } });
  });

  it("leaves the old window open when the closing event's field is refused", () => {
    const before = open([1n, 2n, 3n], 9n);
    expect(() => advance(entryOf({}), before, ev(1, T0 + MINUTE, "abc"))).toThrow("not an integer");
    expect(before).toEqual(open([1n, 2n, 3n], 9n));
  });

  it("counts an event stamped before the open window in that window", () => {
    const { window, fires } = advance(entryOf({}), { ...open([4n, 4n, 5n], 1n), start: T0 + MINUTE }, ev(1, T0, "1"));
    expect(window).toEqual({ start: T0 + MINUTE, value: 2n, fired: false, history: [4n, 4n, 5n] });
    expect(fires).toEqual([]);
  });
});

describe("alertBody", () => {
  const rules = parseRules(
    JSON.stringify({
      rules: [
        { name: "count", descriptor: { eventType: TYPE }, window: "1m", threshold: { count: 2 } },
        { name: "sum", descriptor: { eventType: TYPE }, window: "1m", threshold: { sum: "amount", gte: "-3" } },
        { name: "band", descriptor: { eventType: TYPE }, window: "1m", threshold: { anomaly: { metric: "sum", sum: "amount", k: 2.5, baseline: 5, minBaseline: 3 } } },
        { name: "moves", source: { kind: "transfers", asset: "0xa" }, window: "1h", threshold: { count: 1 } },
      ],
    }),
    "rules.json",
  );

  it("writes a body parseAlert reads back exactly, for every kind of rule", () => {
    const window = { start: T0, value: -2n, fired: true };
    const b = band([1n, 2n, 3n, 9n], "2.5");
    const fires = [{ window }, { window }, { window, anomaly: { side: "below" as const, band: b, baselineWindows: 4 } }, { window }];
    rules.forEach((rule, i) => {
      const text = alertBody(rule, fires[i]!, ev(7, T0 + 1n, "-2"));
      const alert = parseAlert(text);
      expect(serializeAlert(alert)).toBe(text);
      expect(alert).toMatchObject({ id: `${rule.name}:${T0}`, windowEnd: T0 + rule.window, threshold: rule.threshold, value: -2n });
    });
  });
});

describe("runAlert over record sources", () => {
  const long = (hex: string) => `0x${hex.padStart(64, "0")}`;
  const ALICE = long("a11ce");
  const BOB = long("b0b");
  const fixture = (name: string) =>
    readFileSync(join(import.meta.dir, "../../aptos/tests/fixtures", name), "utf8").trim().split("\n").map((line) => parseEvent(line));

  function coin(version: number, eventIndex: number, side: "Withdraw" | "Deposit", account: string, amount: string, timestamp?: bigint): StreamdEvent {
    return {
      type: `0x1::coin::Coin${side}`,
      data: { coin_type: "0x1::aptos_coin::AptosCoin", account, amount },
      version: BigInt(version),
      sequenceNumber: 0n,
      eventIndex,
      ...(timestamp !== undefined && { timestamp }),
    };
  }
  const send = (version: number, amount: string, timestamp?: bigint) => [
    coin(version, 0, "Withdraw", ALICE, amount, timestamp),
    coin(version, 1, "Deposit", BOB, amount, timestamp),
  ];
  /** Coin transfers read no view, but `transfers` needs an adapter that has one. */
  const viewing = (adapter: MemoryAdapter): MemoryAdapter =>
    Object.assign(adapter, { view: async () => Promise.reject(new Error("no views here")) });
  const aptos = (adapter: EventAdapter) =>
    new AptosClient({ aptos: new Aptos(new AptosConfig({ network: Network.MAINNET, clientConfig: { http2: false } })), adapter });
  const sourced = (name: string, source: unknown, threshold: unknown, extra: Record<string, unknown> = {}) => ({
    name,
    source,
    window: "1m",
    threshold,
    ...extra,
  });
  function begin(adapter: MemoryAdapter, list: ReturnType<typeof rules>) {
    const client = aptos(adapter);
    const h = start(adapter, list, {}, client);
    return { ...h, run: h.run.finally(() => client.destroy()) };
  }

  it("fires a transfers count rule on the paired record, and resumes without resending", async () => {
    const adapter = viewing(new MemoryAdapter([...send(1, "5", T0 + 1n), ...send(2, "6", T0 + 2n), ...send(3, "7", T0 + MINUTE)]));
    const list = rules(sourced("moves", { kind: "transfers", asset: "0x1::aptos_coin::AptosCoin", account: BOB }, { count: 2 }));
    const first = begin(adapter, list);
    await until(caughtUp("moves", "1"));
    expect(await first.stop()).toBe(0);
    expect(received).toHaveLength(1);
    expect(received[0]!.body).toMatchObject({
      rule: "moves",
      windowStart: `${T0}`,
      value: "2",
      event: { version: "2", eventIndex: 1, data: { asset: "0x1::aptos_coin::AptosCoin", amount: "6", from: ALICE, to: BOB } },
    });
    adapter.push(...send(4, "8", T0 + MINUTE + 1n));
    const second = begin(adapter, list);
    await until(caughtUp("moves", "2"));
    expect(await second.stop()).toBe(0);
    expect(received.map((r) => r.body.windowStart)).toEqual([`${T0}`, `${T0 + MINUTE}`]);
    expect(versions()).toEqual(["2", "4"]);
  });

  it("sums a swaps rule's amountIn and a sales rule's price at full precision", async () => {
    const [swap] = fixture("swaps.jsonl").filter((e) => e.version === 8049170438n && e.eventIndex === 10);
    const [sale] = fixture("sales.jsonl");
    const adapter = new MemoryAdapter([
      { ...swap!, version: 1n, timestamp: T0 + 1n },
      { ...swap!, version: 2n, timestamp: T0 + 2n },
      { ...sale!, version: 3n, timestamp: T0 + 3n },
    ]);
    const list = rules(
      sourced("volume", { kind: "swaps", protocol: "hyperion" }, { sum: "amountIn", gte: "8000" }),
      sourced("spend", { kind: "sales", marketplace: ["wapal"] }, { sum: "price", gte: "450000000" }),
    );
    const h = begin(adapter, list);
    await until(() => received.length === 2);
    expect(await h.stop()).toBe(0);
    const by = (name: string) => received.find((r) => r.body.rule === name)!.body;
    expect(by("volume")).toMatchObject({ value: "8000", event: { version: "2", data: { protocol: "hyperion", amountIn: "4000" } } });
    expect(by("spend")).toMatchObject({ value: "450000000", event: { version: "3", data: { marketplace: "wapal", price: "450000000" } } });
  });

  it("stops with exit 1 on a record with no timestamp", async () => {
    const adapter = viewing(new MemoryAdapter(send(1, "5")));
    const h = begin(adapter, rules(sourced("moves", { kind: "transfers" }, { count: 5 })));
    expect(await h.run).toBe(1);
    expect(h.errors).toEqual(['streamd: rule "moves": the event at version 1 has no timestamp, so no window can be placed']);
  });

  it("refuses a source the client rejects, naming the rule, before any read", async () => {
    let fetches = 0;
    const adapter = viewing(new MemoryAdapter(send(1, "5", T0)));
    const fetchEvents = adapter.fetchEvents.bind(adapter);
    adapter.fetchEvents = (d, o) => (fetches++, fetchEvents(d, o));
    const list = rules(sourced("ok", { kind: "transfers" }, { count: 1 }), sourced("bad", { kind: "swaps", protocol: "uniswap" }, { count: 1 }));
    const h = begin(adapter, list);
    expect(await h.run).toBe(1);
    expect(h.errors).toHaveLength(1);
    expect(h.errors[0]).toStartWith('streamd: rule "bad": ');
    expect(h.errors[0]).toContain("uniswap");
    await new Promise((r) => setTimeout(r, 20));
    expect(fetches).toBe(0);
  });

  it("refuses a source on a client without record methods", async () => {
    const h = start(new MemoryAdapter([]), rules(sourced("moves", { kind: "transfers" }, { count: 1 })));
    expect(await h.run).toBe(1);
    expect(h.errors).toEqual(['streamd: rule "moves": transfers needs an Aptos client']);
  });
});

describe("runBacktest", () => {
  async function backtest(client: BacktestClient, list: ReturnType<typeof rules>, range: { fromVersion?: bigint; toVersion?: bigint } = {}, signal = new AbortController().signal, headVersion: BacktestIO["headVersion"] = async () => 1_000n) {
    const lines: string[] = [];
    const errors: string[] = [];
    const code = await runBacktest({ network: "mainnet", rules: "rules.json", fromVersion: 0n, toVersion: "head", ...range }, list, {
      client,
      headVersion,
      write: (l) => void lines.push(l),
      error: (m) => void errors.push(m),
      signal,
    });
    return { code, lines, errors };
  }
  const summary = (rule: string, events: number, alerts: number, baselineWindows?: number) =>
    JSON.stringify({ backtest: { rule, events, alerts, ...(baselineWindows !== undefined && { baselineWindows }) } });

  it("prints exactly the bodies a live run POSTs, sending nothing", async () => {
    // One event a minute, then a burst, then a gap that closes empty windows.
    const events = [0, 1, 2, 3, 4, 5, 5, 5, 5, 5, 12, 13].map((minute, i) => ev(i + 1, T0 + BigInt(minute) * MINUTE + BigInt(i), String(i + 1)));
    const list = rules(
      rule("burst", { count: 3 }),
      rule("total", { sum: "amount", gte: "30" }),
      rule("odd", { anomaly: { metric: "count", baseline: 5, minBaseline: 3 } }),
    );
    const adapter = new MemoryAdapter(events);
    const dry = await backtest(new StreamdClient({ adapter }), list);
    expect(received).toHaveLength(0);
    expect(existsSync(cursorFile())).toBe(false);
    expect(dry.code).toBe(0);
    expect(dry.lines.length).toBeGreaterThan(3);

    await runTo(adapter, list, () => received.length === dry.lines.length && ["burst", "total", "odd"].every((name) => existsSync(cursorFile()) && state()[name]?.window?.start === `${T0 + 13n * MINUTE}`));
    expect(received.map((r) => `${r.raw}\n`).sort()).toEqual([...dry.lines].sort());
    const fired = (name: string) => received.filter((r) => r.body.rule === name).length;
    expect(dry.errors).toEqual([summary("burst", 12, fired("burst")), summary("total", 12, fired("total")), summary("odd", 12, fired("odd"), 5)]);
    expect(fired("odd")).toBeGreaterThan(0);
  });

  it("gives every rule the range that ended at the head when the run began", async () => {
    const adapter = new MemoryAdapter([ev(1, T0), ev(2, T0 + 1n)]);
    let reads = 0;
    const head = async () => {
      reads++;
      const newest = await adapter.getHeadVersion();
      adapter.push(ev(3, T0 + 2n));
      return newest;
    };
    const list = rules(rule("a", { count: 9 }), rule("b", { count: 9 }));
    const { errors } = await backtest(new StreamdClient({ adapter }), list, {}, undefined, head);
    expect(errors).toEqual([summary("a", 2, 0), summary("b", 2, 0)]);
    expect(reads).toBe(1);
    const failed = await backtest(new StreamdClient({ adapter }), list, {}, undefined, async () => Promise.reject(new StreamdError("refused")));
    expect([failed.code, failed.errors]).toEqual([1, ["streamd: cannot read the head version: refused"]]);
  });

  it("retries the head read, and an interrupt ends one that hangs", async () => {
    const client = new StreamdClient({ adapter: new MemoryAdapter([ev(1, T0)]) });
    let calls = 0;
    const flaky = async () => {
      if (++calls === 1) throw new StreamdNetworkError("limited", 429);
      return 1n;
    };
    expect((await backtest(client, rules(rule("a", { count: 9 })), {}, undefined, flaky)).errors).toEqual([summary("a", 1, 0)]);
    const stop = new AbortController();
    setTimeout(() => stop.abort(), 5);
    const hung = await backtest(client, rules(rule("a", { count: 9 })), {}, stop.signal, () => new Promise(() => {}));
    expect([hung.code, hung.errors]).toEqual([0, []]);
  });

  it("reads only the range, and applies where before counting", async () => {
    const client = new StreamdClient({ adapter: new MemoryAdapter([1, 2, 3, 4].map((v) => ev(v, T0 + BigInt(v), String(v)))) });
    const { lines, errors } = await backtest(client, rules(rule("big", { count: 1 }, { where: ["amount>=2"] })), { fromVersion: 1n, toVersion: 3n });
    expect(lines.map((l) => (JSON.parse(l) as Alert).event.version)).toEqual(["2"]);
    expect(errors).toEqual([summary("big", 2, 1)]);
  });

  it("tells a rule whose baseline was too short from one that never crossed", async () => {
    const client = new StreamdClient({ adapter: new MemoryAdapter([ev(1, T0), ev(2, T0 + MINUTE), ev(3, T0 + 2n * MINUTE)]) });
    const { lines, errors } = await backtest(client, rules(rule("odd", { anomaly: { metric: "count" } }), rule("burst", { count: 9 })));
    expect(lines).toEqual([]);
    expect(errors).toEqual([summary("odd", 3, 0, 1), summary("burst", 3, 0)]);
  });

  it("reads record rules through the client's range reads, with their narrowing", async () => {
    const seen: unknown[] = [];
    const record = { ...ev(1, T0), data: { amount: 5n, amountIn: 5n, price: 5n } };
    const read = async (filter: object) => (seen.push(filter), [record]);
    const client = {
      iterateEvents: () => { throw new Error("not read"); },
      iterateTransfers: async function* (filter: object) { yield* await read(filter); },
      getSwaps: read,
      getSales: read,
    } as unknown as BacktestClient;
    const source = (name: string, from: object, sum: string) => ({ name, source: from, window: "1m", threshold: { sum, gte: "5" } });
    const { code, lines } = await backtest(client, rules(
      source("t", { kind: "transfers", asset: "0xa", account: "0x1" }, "amount"),
      source("w", { kind: "swaps", protocol: "hyperion", asset: "0xa" }, "amountIn"),
      source("s", { kind: "sales", marketplace: ["wapal"], token: "0xb" }, "price"),
    ));
    expect(code).toBe(0);
    expect(lines.map((l) => (JSON.parse(l) as Alert).rule)).toEqual(["t", "w", "s"]);
    expect(seen).toMatchObject([{ asset: "0xa", account: "0x1", toVersion: 1000n }, { protocol: ["hyperion"], asset: "0xa" }, { marketplace: ["wapal"], token: "0xb" }]);
  });

  it("skips a field that does not sum, and stops on a missing timestamp or a failed read", async () => {
    const list = rules(rule("total", { sum: "amount", gte: "10" }));
    const skipped = await backtest(new StreamdClient({ adapter: new MemoryAdapter([ev(1, T0, "abc"), ev(2, T0, "10")]) }), list);
    expect(skipped).toMatchObject({ code: 0, errors: [expect.stringContaining("skipping the event at version 1"), summary("total", 2, 1)] });
    const untimed = await backtest(new StreamdClient({ adapter: new MemoryAdapter([ev(1, undefined)]) }), list);
    expect(untimed).toMatchObject({ code: 1, errors: [expect.stringContaining("has no timestamp")] });
    const failed = await backtest({ iterateEvents: () => { throw new Error("boom"); } }, list);
    expect(failed).toMatchObject({ code: 1, errors: ['streamd: rule "total": boom'] });
  });

  it("exits 0 when interrupted", async () => {
    const controller = new AbortController();
    controller.abort();
    const { code, errors } = await backtest(new StreamdClient({ adapter: new MemoryAdapter([ev(1, T0)]) }), rules(rule("a", { count: 1 })), {}, controller.signal);
    expect({ code, errors }).toEqual({ code: 0, errors: [] });
  });
});
