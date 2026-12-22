import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { createHash, createHmac } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deliver, runForward } from "../src/forward.js";
import type { Attempt, ForwardIO, Sink } from "../src/forward.js";
import type { ForwardOptions } from "../src/args.js";
import type { KafkaLike, KafkaMessage } from "../src/kafka.js";
import type { NatsLike, NatsReply } from "../src/nats.js";
import type { RedisLike } from "../src/redis.js";
import { MemoryAdapter, StreamdClient, StreamdError, verifyWebhook } from "@streamd/core";
import type { EventAdapter, StreamdEvent } from "@streamd/core";

const TYPE = "0x1::coin::DepositEvent";
const SECRET = "s3cret-token";

function ev(version: number): StreamdEvent {
  return {
    type: TYPE,
    data: { amount: BigInt(version * 10) },
    version: BigInt(version),
    sequenceNumber: 0n,
    eventIndex: 0,
  };
}

interface Received {
  body: unknown;
  raw: string;
  headers: Headers;
}

type Handler = (received: Received, n: number) => Response | Promise<Response>;

let server: ReturnType<typeof Bun.serve>;
let handler: Handler;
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
      const entry = { body: JSON.parse(raw) as unknown, raw, headers: req.headers };
      received.push(entry);
      return handler(entry, received.length);
    },
  });
  dir = mkdtempSync(join(tmpdir(), "streamd-forward-"));
});

afterEach(() => {
  server.stop(true);
  rmSync(dir, { recursive: true, force: true });
});

const cursorFile = () => join(dir, "cursor");

const options = (extra: Partial<ForwardOptions> = {}): ForwardOptions => ({
  descriptor: { kind: "module", eventType: TYPE },
  network: "mainnet",
  pollInterval: 1,
  to: `http://127.0.0.1:${server.port}/hook?token=${SECRET}`,
  cursorFile: cursorFile(),
  retries: 3,
  timeout: 2000,
  headers: {},
  ...extra,
});

function harness(adapter: EventAdapter, headVersion = () => adapter.getHeadVersion!({ kind: "module", eventType: TYPE })) {
  const controller = new AbortController();
  const errors: string[] = [];
  const io: ForwardIO = {
    client: new StreamdClient({ adapter }),
    error: (m) => void errors.push(m),
    signal: controller.signal,
    retryDelay: 1,
    headVersion,
  };
  return { io, errors, controller };
}

async function until(condition: () => boolean, ms = 2000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await new Promise((r) => setTimeout(r, 2));
  }
}

const versions = (r: Received) => (r.body as { version: string }[]).map((e) => e.version);

describe("runForward signing", () => {
  const signature = (raw: string, secret: string) =>
    `sha256=${createHmac("sha256", secret).update(raw, "utf8").digest("hex")}`;

  async function forward(events: StreamdEvent[], extra: Partial<ForwardOptions>, done: () => boolean) {
    const h = harness(new MemoryAdapter(events));
    const run = runForward(options(extra), h.io);
    await until(done);
    h.controller.abort();
    await run;
    return h;
  }

  it("signs the exact bytes of the body, non-ASCII included", async () => {
    const event = { ...ev(1), data: { memo: "caf\u00e9 \ud83d\ude80" } };
    await forward([event], { secret: "key" }, () => existsSync(cursorFile()));
    const { raw, headers } = received[0]!;
    expect(raw).toContain("caf\u00e9");
    expect(headers.get("x-streamd-signature")).toBe(signature(raw, "key"));
    expect(headers.get("x-streamd-signature")).toMatch(/^sha256=[0-9a-f]{64}$/);
  });

  it("signs what verifyWebhook accepts, and only for that body and secret", async () => {
    const event = { ...ev(1), data: { memo: "caf\u00e9 \ud83d\ude80" } };
    await forward([event], { secret: "key" }, () => existsSync(cursorFile()));
    const { raw, headers } = received[0]!;
    const header = headers.get("x-streamd-signature");
    expect(await verifyWebhook(raw, header, "key")).toBe(true);
    expect(await verifyWebhook(new TextEncoder().encode(raw), header, "key")).toBe(true);
    expect(await verifyWebhook(raw, header, "other")).toBe(false);
    expect(await verifyWebhook(raw.replace("caf", "cab"), header, "key")).toBe(false);
  });

  it("sends the same signature on a retry", async () => {
    handler = (_r, n) => new Response("", { status: n === 1 ? 500 : 200 });
    await forward([ev(1)], { secret: "key" }, () => existsSync(cursorFile()));
    expect(received).toHaveLength(2);
    expect(received[1]!.headers.get("x-streamd-signature")).toBe(received[0]!.headers.get("x-streamd-signature"));
    expect(received[1]!.headers.get("x-streamd-signature")).toBe(signature(received[1]!.raw, "key"));
  });

  it("sends no signature without a secret", async () => {
    await forward([ev(1)], {}, () => existsSync(cursorFile()));
    expect(received[0]!.headers.has("x-streamd-signature")).toBe(false);
  });

  it("keeps the other headers alongside the signature", async () => {
    await forward([ev(1)], { secret: "key", headers: { authorization: "Bearer t" } }, () => existsSync(cursorFile()));
    expect(received[0]!.headers.get("authorization")).toBe("Bearer t");
    expect(received[0]!.headers.get("x-streamd-signature")).toBeTruthy();
  });

  it("never prints the secret", async () => {
    handler = () => new Response("", { status: 400 });
    const h = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(options({ secret: SECRET, to: `http://127.0.0.1:${server.port}/hook` }), h.io)).toBe(1);
    expect(h.errors.length).toBeGreaterThan(0);
    expect(h.errors.join("\n")).not.toContain(SECRET);
  });
});

describe("runForward", () => {
  it("POSTs a batch as a JSON array and checkpoints after the ack", async () => {
    const { io, errors, controller } = harness(new MemoryAdapter([ev(1), ev(2)]));
    const run = runForward(options({ headers: { Authorization: `Bearer ${SECRET}` } }), io);
    await until(() => existsSync(cursorFile()));
    controller.abort();
    expect(await run).toBe(0);

    expect(received).toHaveLength(1);
    expect(received[0]!.body).toEqual([
      { type: TYPE, data: { amount: "10" }, version: "1", sequenceNumber: "0", eventIndex: 0 },
      { type: TYPE, data: { amount: "20" }, version: "2", sequenceNumber: "0", eventIndex: 0 },
    ]);
    expect(received[0]!.headers.get("content-type")).toBe("application/json");
    expect(received[0]!.headers.get("authorization")).toBe(`Bearer ${SECRET}`);
    expect(readFileSync(cursorFile(), "utf8")).toBe("2\n");
    expect(errors).toEqual([]);
  });

  it("resumes from the cursor file without redelivering", async () => {
    writeFileSync(cursorFile(), "2\n");
    const { io, controller } = harness(new MemoryAdapter([ev(1), ev(2), ev(3)]));
    const run = runForward(options({ fromVersion: 1n }), io);
    await until(() => readFileSync(cursorFile(), "utf8") === "3\n");
    controller.abort();
    expect(await run).toBe(0);
    expect(received.map(versions)).toEqual([["3"]]);
  });

  it("retries a 500 with backoff, then delivers", async () => {
    handler = (_r, n) => new Response("", { status: n < 3 ? 500 : 200 });
    const { io, errors, controller } = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(options(), io);
    await until(() => existsSync(cursorFile()));
    controller.abort();
    expect(await run).toBe(0);
    expect(received).toHaveLength(3);
    expect(errors).toEqual([
      "streamd: delivery failed (attempt 1/4): HTTP 500; retrying in 1ms",
      "streamd: delivery failed (attempt 2/4): HTTP 500; retrying in 2ms",
    ]);
  });

  it("waits the Retry-After time on a 429 instead of the backoff", async () => {
    handler = (_r, n) =>
      new Response("", n === 1 ? { status: 429, headers: { "retry-after": "0" } } : {});
    const { io, errors, controller } = harness(new MemoryAdapter([ev(1)]));
    io.retryDelay = 60_000;
    const run = runForward(options(), io);
    await until(() => existsSync(cursorFile()));
    controller.abort();
    expect(await run).toBe(0);
    expect(errors).toEqual(["streamd: delivery failed (attempt 1/4): HTTP 429; retrying in 0ms"]);
  });

  it("exits 1 past the retry bound, leaving no cursor", async () => {
    handler = () => new Response("", { status: 503 });
    const { io, errors } = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(options({ retries: 1 }), io)).toBe(1);
    expect(received).toHaveLength(2);
    expect(errors.at(-1)).toBe("streamd: delivery failed: HTTP 503");
    expect(existsSync(cursorFile())).toBe(false);
  });

  it("keeps the last acknowledged cursor when a later batch fails", async () => {
    const pages = [
      { events: [ev(1)], nextCursor: "a", hasMore: true },
      { events: [ev(2)], nextCursor: "b", hasMore: false },
    ];
    const adapter: EventAdapter = {
      fetchEvents: async (_d, { cursor }) => pages[cursor === "a" ? 1 : 0]!,
    };
    handler = (_r, n) => new Response("", { status: n === 1 ? 200 : 400 });
    const { io, errors } = harness(adapter);
    expect(await runForward(options(), io)).toBe(1);
    expect(received.map(versions)).toEqual([["1"], ["2"]]);
    expect(errors).toEqual(["streamd: delivery failed: HTTP 400"]);
    expect(readFileSync(cursorFile(), "utf8")).toBe("a\n");
  });

  it("exits 1 at once on a 400 for the first batch, leaving no cursor", async () => {
    handler = () => new Response("", { status: 400 });
    const { io, errors } = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(options(), io)).toBe(1);
    expect(received).toHaveLength(1);
    expect(errors).toEqual(["streamd: delivery failed: HTTP 400"]);
    expect(existsSync(cursorFile())).toBe(false);
  });

  it("aborts during a retry wait without advancing", async () => {
    handler = () => new Response("", { status: 500 });
    const { io, errors, controller } = harness(new MemoryAdapter([ev(1)]));
    io.retryDelay = 60_000;
    const run = runForward(options(), io);
    await until(() => errors.length === 1);
    controller.abort();
    expect(await run).toBe(0);
    expect(received).toHaveLength(1);
    expect(existsSync(cursorFile())).toBe(false);
  });

  it("exits 1 when the cursor file cannot be written", async () => {
    const { io, errors } = harness(new MemoryAdapter([ev(1)]));
    const code = await runForward(options({ cursorFile: join(dir, "missing", "cursor") }), io);
    expect(code).toBe(1);
    expect(received).toHaveLength(1);
    expect(errors[0]).toMatch(/^streamd: cannot write cursor file:/);
  });

  it("refuses to write through a link planted at the temp name", async () => {
    const target = join(dir, "target");
    writeFileSync(target, "keep");
    symlinkSync(target, `${cursorFile()}.${process.pid}.tmp`);
    const { io, controller } = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(options(), io);
    await until(() => existsSync(cursorFile()));
    controller.abort();
    expect(await run).toBe(0);
    expect(readFileSync(target, "utf8")).toBe("keep");
    expect(readFileSync(cursorFile(), "utf8")).toBe("1\n");
  });

  it("never prints the URL on a connection error", async () => {
    const { io, errors } = harness(new MemoryAdapter([ev(1)]));
    const code = await runForward(options({ to: `http://127.0.0.1:1/?token=${SECRET}`, retries: 0 }), io);
    expect(code).toBe(1);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatch(/^streamd: delivery failed: /);
    expect(errors.join("\n")).not.toContain(SECRET);
  });

  it("stops without advancing when the batch callback throws", async () => {
    writeFileSync(cursorFile(), "0\n");
    handler = () => new Response("", { status: 500 });
    const { io } = harness(new MemoryAdapter([ev(1)]));
    let reports = 0;
    io.error = () => {
      reports++;
      throw new Error("stderr closed");
    };
    expect(await runForward(options(), io)).toBe(1);
    expect(received).toHaveLength(1);
    expect(reports).toBeGreaterThan(0);
    expect(readFileSync(cursorFile(), "utf8")).toBe("0\n");
  });

  it("sends a given content-type instead of the default", async () => {
    const { io, controller } = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(options({ headers: { "content-type": "text/plain" } }), io);
    await until(() => existsSync(cursorFile()));
    controller.abort();
    expect(await run).toBe(0);
    expect(received[0]!.headers.get("content-type")).toBe("text/plain");
  });

  it("does not follow redirects", async () => {
    handler = () => new Response("", { status: 307, headers: { location: "http://127.0.0.1:1/" } });
    const { io, errors } = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(options(), io)).toBe(1);
    expect(received).toHaveLength(1);
    expect(errors).toEqual(["streamd: delivery failed: HTTP 307"]);
  });

  it("times out a request and never prints the URL or headers", async () => {
    handler = () => new Promise(() => {});
    const { io, errors } = harness(new MemoryAdapter([ev(1)]));
    const code = await runForward(
      options({ timeout: 20, retries: 0, headers: { Authorization: SECRET } }),
      io,
    );
    expect(code).toBe(1);
    expect(errors).toEqual(["streamd: delivery failed: request timed out after 20ms"]);
    expect(errors.join("\n")).not.toContain(SECRET);
  });

  it("abandons an in-flight POST on abort without advancing", async () => {
    writeFileSync(cursorFile(), "0\n");
    handler = () => new Promise(() => {});
    const { io, errors, controller } = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(options(), io);
    await until(() => received.length === 1);
    controller.abort();
    expect(await run).toBe(0);
    expect(readFileSync(cursorFile(), "utf8")).toBe("0\n");
    expect(errors).toEqual([]);
  });

  it("exits 1 when polling stops on an error", async () => {
    const adapter: EventAdapter = {
      fetchEvents: async () => {
        throw new StreamdError("Not a cursor this adapter issued: x");
      },
    };
    const { io, errors } = harness(adapter);
    expect(await runForward(options(), io)).toBe(1);
    expect(errors).toEqual([
      "streamd: Polling stopped on invalid input: Not a cursor this adapter issued: x",
    ]);
    expect(received).toEqual([]);
  });

  it("exits 1 on an empty cursor file", async () => {
    writeFileSync(cursorFile(), "\n");
    const { io, errors } = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(options(), io)).toBe(1);
    expect(errors).toEqual([`streamd: cannot read cursor file: cursor file is empty: ${cursorFile()}`]);
  });

  it("exits 0 at once when the signal is already aborted", async () => {
    const { io, controller } = harness(new MemoryAdapter([ev(1)]));
    controller.abort();
    expect(await runForward(options(), io)).toBe(0);
    expect(received).toEqual([]);
  });
});

describe("runForward --from-time", () => {
  it("passes the time through with any saved cursor, which the poller prefers", async () => {
    const dir = mkdtempSync(join(tmpdir(), "streamd-forward-time-"));
    const seen: Record<string, unknown>[] = [];
    const client = {
      onBatch: (_d: unknown, _cb: unknown, listener: Record<string, unknown>) => {
        seen.push(listener);
        return { unsubscribe() {}, active: true, cursor: undefined };
      },
    };
    const run = async (cursorFile: string) => {
      const controller = new AbortController();
      const running = runForward(
        {
          descriptor: { kind: "module", eventType: ["0x1::m::E"] },
          network: "mainnet",
          fromTime: 123n,
          to: "https://h.example",
          cursorFile,
          retries: 0,
          timeout: 1000,
          headers: {},
        },
        { client: client as never, error: () => {}, signal: controller.signal, headVersion: async () => 0n },
      );
      controller.abort();
      await running;
    };
    await run(join(dir, "none.cursor"));
    expect(seen[0]).toMatchObject({ fromTime: 123n });
    expect(seen[0]).not.toHaveProperty("cursor");
    const saved = join(dir, "saved.cursor");
    writeFileSync(saved, "abc");
    await run(saved);
    expect(seen[1]).toMatchObject({ cursor: "abc" });
  });
});

describe("runForward --to-version and --batch-size", () => {
  const range = (...vs: number[]) => new MemoryAdapter(vs.map(ev));
  const bounded = (toVersion: bigint, batchSize: number) => options({ fromVersion: 0n, toVersion, batchSize });

  it("POSTs at most batch-size events, then exits 0 on catching up with the cursor saved", async () => {
    const { io, errors } = harness(range(1, 2, 3, 4, 5));
    expect(await runForward(bounded(5n, 2), io)).toBe(0);
    expect(received.map(versions)).toEqual([["1", "2"], ["3", "4"], ["5"]]);
    expect(readFileSync(cursorFile(), "utf8")).toBe("5\n");
    expect(errors).toEqual([]);
  });

  it("never sends past the bound, and leaves the cursor before the page that crossed it", async () => {
    const { io } = harness(range(1, 2, 3, 4, 5));
    expect(await runForward(bounded(3n, 2), io)).toBe(0);
    expect(received.map(versions)).toEqual([["1", "2"], ["3"]]);
    expect(readFileSync(cursorFile(), "utf8")).toBe("2\n");
  });

  it("ends without a POST on a page wholly past the bound", async () => {
    const { io } = harness(range(1, 2, 10, 11));
    expect(await runForward(bounded(5n, 2), io)).toBe(0);
    expect(received.map(versions)).toEqual([["1", "2"]]);
    expect(readFileSync(cursorFile(), "utf8")).toBe("2\n");
  });

  // A scan returns whole transactions, so a page can hold more than the limit asked for.
  const overflowing = (...vs: number[]): EventAdapter => {
    const memory = range(...vs);
    return {
      fetchEvents: async (_d, o) =>
        o.cursor === undefined
          ? { events: vs.map(ev), nextCursor: String(vs.at(-1)), hasMore: false }
          : { events: [], nextCursor: o.cursor, hasMore: false },
      getHeadVersion: () => memory.getHeadVersion(),
    };
  };

  it("splits a page larger than batch-size into several POSTs", async () => {
    const { io } = harness(overflowing(1, 2, 3, 4, 5));
    expect(await runForward(bounded(5n, 2), io)).toBe(0);
    expect(received.map(versions)).toEqual([["1", "2"], ["3", "4"], ["5"]]);
    expect(readFileSync(cursorFile(), "utf8")).toBe("5\n");
  });

  it("keeps the cursor before a split page when a later POST of it fails", async () => {
    handler = (_r, n) => new Response("", { status: n === 2 ? 400 : 200 });
    const { io } = harness(overflowing(1, 2, 3, 4, 5));
    expect(await runForward(bounded(5n, 2), io)).toBe(1);
    expect(received.map(versions)).toEqual([["1", "2"], ["3", "4"]]);
    expect(existsSync(cursorFile())).toBe(false);
  });

  it("resumes a bounded run from the cursor file", async () => {
    writeFileSync(cursorFile(), "2\n");
    const { io } = harness(range(1, 2, 3, 4));
    expect(await runForward(bounded(3n, 10), io)).toBe(0);
    expect(received.map(versions)).toEqual([["3"]]);
  });

  it("refuses a bound above the head, and a failed head read, before subscribing", async () => {
    const adapter = range(1, 2);
    const calls: string[] = [];
    const watched: EventAdapter = { ...adapter, fetchEvents: (d, o) => (calls.push("fetch"), adapter.fetchEvents(d, o)) };
    const above = harness(watched, async () => 2n);
    expect(await runForward(bounded(3n, 10), above.io)).toBe(1);
    expect(above.errors).toEqual(["streamd: --to-version 3 is above the head version 2"]);
    const failing = harness(watched, async () => {
      throw new StreamdError("node down");
    });
    expect(await runForward(bounded(1n, 10), failing.io)).toBe(1);
    expect(failing.errors).toEqual(["streamd: cannot read the head version: node down"]);
    expect(calls).toEqual([]);
    expect(received).toEqual([]);
  });

  it("does not read the head without a bound", async () => {
    let reads = 0;
    const { io, controller } = harness(range(1), async () => (reads++, 0n));
    const run = runForward(options({ fromVersion: 0n }), io);
    await until(() => existsSync(cursorFile()));
    controller.abort();
    expect(await run).toBe(0);
    expect(reads).toBe(0);
  });
});

describe("runForward filter", () => {
  it("posts only matching events", async () => {
    const h = harness(new MemoryAdapter([ev(1), ev(2), ev(3), ev(4)]));
    const filter = { senders: [], functions: [], where: [{ path: "amount", op: ">" as const, value: "15" }, { path: "amount", op: "<" as const, value: "40" }] };
    expect(await runForward(options({ fromVersion: 0n, toVersion: 4n, filter }), h.io)).toBe(0);
    expect(received.flatMap(versions)).toEqual(["2", "3"]);
  });
});

describe("runForward decode", () => {
  it("reports an event that does not decode and posts the rest", async () => {
    const odd: StreamdEvent = { ...ev(2), data: { amount: { nested: true } } };
    const h = harness(new MemoryAdapter([ev(1), odd, ev(3)]));
    expect(await runForward(options({ fromVersion: 0n, toVersion: 3n, decode: ["amount"] }), h.io)).toBe(0);
    expect(received.flatMap(versions)).toEqual(["1", "3"]);
    expect(h.errors.join()).toContain('Cannot decode field "amount" of 2:0');
  });
});

describe("deliver", () => {
  function sink(results: Attempt[]) {
    const bodies: string[] = [];
    const fake: Sink = {
      send: async (body) => {
        bodies.push(body);
        return results.shift() ?? { ok: true };
      },
    };
    return { fake, bodies };
  }
  const io = (signal = new AbortController().signal, errors: string[] = []) => ({
    error: (m: string) => void errors.push(m),
    signal,
    retryDelay: 1,
  });

  it("retries a retryable failure, then reports the ack", async () => {
    const { fake, bodies } = sink([{ ok: false, failure: "down", retryable: true }]);
    const errors: string[] = [];
    expect(await deliver("[1]", fake, 3, io(undefined, errors))).toBe(true);
    expect(bodies).toEqual(["[1]", "[1]"]);
    expect(errors).toEqual(["streamd: delivery failed (attempt 1/4): down; retrying in 1ms"]);
  });

  it("gives up past the retry bound", async () => {
    const down = { ok: false, failure: "down", retryable: true };
    const { fake, bodies } = sink([down, down, down]);
    const errors: string[] = [];
    expect(await deliver("[]", fake, 1, io(undefined, errors))).toBe(false);
    expect(bodies).toHaveLength(2);
    expect(errors.at(-1)).toBe("streamd: delivery failed: down");
  });

  it("fails at once on a failure that is not retryable", async () => {
    const { fake, bodies } = sink([{ ok: false, failure: "refused" }]);
    expect(await deliver("[]", fake, 5, io())).toBe(false);
    expect(bodies).toHaveLength(1);
  });

  it("waits retryAfter instead of the backoff", async () => {
    const { fake } = sink([{ ok: false, failure: "busy", retryable: true, retryAfter: 30 }]);
    const errors: string[] = [];
    const started = Date.now();
    expect(await deliver("[]", fake, 1, io(undefined, errors))).toBe(true);
    expect(Date.now() - started).toBeGreaterThanOrEqual(25);
    expect(errors[0]).toEndWith("retrying in 30ms");
  });

  it("stops during the wait on abort", async () => {
    const controller = new AbortController();
    const { fake, bodies } = sink([{ ok: false, failure: "busy", retryable: true, retryAfter: 10_000 }]);
    setTimeout(() => controller.abort(), 5);
    expect(await deliver("[]", fake, 3, io(controller.signal))).toBe(false);
    expect(bodies).toHaveLength(1);
  });
});

describe("runForward to Redis", () => {
  const PASSWORD = "pw-s3cret";
  const REDIS = `redis://streamd:${PASSWORD}@127.0.0.1:6379/0`;
  type Reply = (n: number) => Promise<unknown>;

  function fakeRedis(reply: Reply = async (n) => `${n}-0`) {
    const calls: { command: string; args: string[] }[] = [];
    const state = { closed: 0, opened: [] as unknown[] };
    const client: RedisLike = {
      send: (command, args) => {
        calls.push({ command, args });
        return reply(calls.length);
      },
      close: () => void state.closed++,
    };
    const open = (url: string, timeout: number) => {
      state.opened.push([url, timeout]);
      return client;
    };
    return { calls, state, open };
  }

  const redisOptions = (extra: Partial<ForwardOptions> = {}) => options({ to: REDIS, stream: "aptos:deposits", ...extra });

  async function forwardTo(fake: ReturnType<typeof fakeRedis>, events: StreamdEvent[], extra: Partial<ForwardOptions>, done: () => boolean) {
    const h = harness(new MemoryAdapter(events));
    const run = runForward(redisOptions(extra), { ...h.io, redis: fake.open });
    await until(done);
    h.controller.abort();
    return { ...h, code: await run };
  }

  it("adds one entry per batch with the webhook body, and checkpoints after the reply", async () => {
    const fake = fakeRedis();
    const { code, errors } = await forwardTo(fake, [ev(1), ev(2)], {}, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.state.opened).toEqual([[REDIS, 2000]]);
    expect(fake.calls).toEqual([
      {
        command: "XADD",
        args: [
          "aptos:deposits",
          "*",
          "body",
          '[{"type":"0x1::coin::DepositEvent","data":{"amount":"10"},"version":"1","sequenceNumber":"0","eventIndex":0},' +
            '{"type":"0x1::coin::DepositEvent","data":{"amount":"20"},"version":"2","sequenceNumber":"0","eventIndex":0}]',
        ],
      },
    ]);
    expect(readFileSync(cursorFile(), "utf8")).toBe("2\n");
    expect(fake.state.closed).toBe(1);
    expect(errors).toEqual([]);
  });

  it("adds a signature field that verifyWebhook accepts", async () => {
    const fake = fakeRedis();
    await forwardTo(fake, [{ ...ev(1), data: { memo: "café" } }], { secret: "key" }, () => existsSync(cursorFile()));
    const [stream, id, bodyField, body, signatureField, signature] = fake.calls[0]!.args;
    expect([stream, id, bodyField, signatureField]).toEqual(["aptos:deposits", "*", "body", "signature"]);
    expect(await verifyWebhook(body!, signature, "key")).toBe(true);
    expect(await verifyWebhook(body!, signature, "other")).toBe(false);
  });

  it("writes no cursor until the reply arrives", async () => {
    let ack!: () => void;
    const fake = fakeRedis(() => new Promise((resolve) => (ack = () => resolve("1-0"))));
    const h = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(redisOptions(), { ...h.io, redis: fake.open });
    await until(() => fake.calls.length === 1);
    await new Promise((r) => setTimeout(r, 20));
    expect(existsSync(cursorFile())).toBe(false);
    ack();
    await until(() => existsSync(cursorFile()));
    h.controller.abort();
    expect(await run).toBe(0);
  });

  it.each([
    ["a lost connection", new Error("Connection closed")],
    ["a transient reply", new Error("LOADING Redis is loading the dataset in memory")],
    ["an out-of-memory reply", new Error("OOM command not allowed when used memory > 'maxmemory'.")],
  ])("retries %s, then delivers", async (_label, failure) => {
    const fake = fakeRedis(async (n) => {
      if (n === 1) throw failure;
      return "1-0";
    });
    const { code, errors } = await forwardTo(fake, [ev(1)], {}, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.calls).toHaveLength(2);
    expect(errors).toEqual([`streamd: delivery failed (attempt 1/4): ${failure.message}; retrying in 1ms`]);
  });

  it.each([["WRONGTYPE Operation against a key holding the wrong kind of value"], ["NOPERM this user has no permissions"], ["ERR syntax error"]])(
    "fails at once on %s, exiting 1 with no cursor",
    async (reply) => {
      const fake = fakeRedis(async () => {
        throw new Error(reply);
      });
      const h = harness(new MemoryAdapter([ev(1)]));
      expect(await runForward(redisOptions(), { ...h.io, redis: fake.open })).toBe(1);
      expect(fake.calls).toHaveLength(1);
      expect(existsSync(cursorFile())).toBe(false);
      expect(h.errors).toEqual([`streamd: delivery failed: ${reply}`]);
      expect(fake.state.closed).toBe(1);
    },
  );

  it("times out a hung XADD, closing the connection, then retries", async () => {
    const fake = fakeRedis((n) => (n === 1 ? new Promise(() => {}) : Promise.resolve("1-0")));
    const { code, errors } = await forwardTo(fake, [ev(1)], { timeout: 20 }, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.calls).toHaveLength(2);
    expect(errors).toEqual(["streamd: delivery failed (attempt 1/4): XADD timed out after 20ms; retrying in 1ms"]);
    // Once for the timeout, once at the end.
    expect(fake.state.closed).toBe(2);
  });

  it("abandons an in-flight XADD on abort without advancing", async () => {
    writeFileSync(cursorFile(), "0\n");
    const fake = fakeRedis(() => new Promise(() => {}));
    const h = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(redisOptions(), { ...h.io, redis: fake.open });
    await until(() => fake.calls.length === 1);
    h.controller.abort();
    expect(await run).toBe(0);
    expect(readFileSync(cursorFile(), "utf8")).toBe("0\n");
    expect(h.errors).toEqual([]);
  });

  it("never prints the URL or its password", async () => {
    const fake = fakeRedis(async () => {
      throw new Error(`WRONGPASS for ${REDIS} with ${PASSWORD}`);
    });
    const h = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(redisOptions(), { ...h.io, redis: fake.open })).toBe(1);
    expect(h.errors).toHaveLength(1);
    expect(h.errors[0]).toStartWith("streamd: delivery failed: WRONGPASS for redis://streamd:***@127.0.0.1:6379/0");
    expect(h.errors.join("\n")).not.toContain(PASSWORD);
  });

  it("exits 1 when the client cannot be opened, before subscribing", async () => {
    const h = harness(new MemoryAdapter([ev(1)]));
    const open = async (url: string) => {
      throw new Error(`no driver for ${url}`);
    };
    expect(await runForward(redisOptions(), { ...h.io, redis: open })).toBe(1);
    expect(h.errors).toEqual(["streamd: cannot open the Redis client: no driver for redis://streamd:***@127.0.0.1:6379/0"]);
    expect(existsSync(cursorFile())).toBe(false);
  });

  it("exits 0 without subscribing when aborted while the client opens", async () => {
    const fake = fakeRedis();
    const h = harness(new MemoryAdapter([ev(1)]));
    const open = async (url: string, timeout: number) => {
      h.controller.abort();
      return fake.open(url, timeout);
    };
    expect(await runForward(redisOptions(), { ...h.io, redis: open })).toBe(0);
    expect(fake.calls).toEqual([]);
    expect(fake.state.closed).toBe(1);
  });

  it("resumes from the cursor file and delivers through the same rule as webhooks", async () => {
    writeFileSync(cursorFile(), "1\n");
    const fake = fakeRedis();
    await forwardTo(fake, [ev(1), ev(2)], { fromVersion: 1n }, () => readFileSync(cursorFile(), "utf8") === "2\n");
    expect(fake.calls).toHaveLength(1);
    expect(JSON.parse(fake.calls[0]!.args[3]!)).toEqual([
      { type: TYPE, data: { amount: "20" }, version: "2", sequenceNumber: "0", eventIndex: 0 },
    ]);
  });
});

describe("runForward to NATS", () => {
  const PASSWORD = "pw-s3cret";
  const TOKEN = "tok-s3cret";
  const NATS = `nats://streamd:${PASSWORD}@127.0.0.1:4222`;
  const BODY =
    '[{"type":"0x1::coin::DepositEvent","data":{"amount":"10"},"version":"1","sequenceNumber":"0","eventIndex":0}]';
  type Reply = (n: number) => Promise<NatsReply>;
  const ack = (seq: number, extra = ""): NatsReply => ({ data: `{"stream":"DEPOSITS","seq":${seq}${extra}}` });

  function fakeNats(reply: Reply = async (n) => ack(n)) {
    const calls: { subject: string; headers: Record<string, string>; body: string }[] = [];
    const state = { closed: 0, opened: [] as string[] };
    const client: NatsLike = {
      // Like connectNats, a publish rejects once its signal aborts.
      request: (subject, headers, body, signal) => {
        calls.push({ subject, headers, body });
        return Promise.race([
          reply(calls.length),
          new Promise<never>((_resolve, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true })),
        ]);
      },
      close: () => void state.closed++,
    };
    const open = (url: string) => {
      state.opened.push(url);
      return client;
    };
    return { calls, state, open };
  }

  const natsOptions = (extra: Partial<ForwardOptions> = {}) => options({ to: NATS, subject: "aptos.deposits", ...extra });

  async function forwardTo(fake: ReturnType<typeof fakeNats>, events: StreamdEvent[], extra: Partial<ForwardOptions>, done: () => boolean) {
    const h = harness(new MemoryAdapter(events));
    const run = runForward(natsOptions(extra), { ...h.io, nats: fake.open });
    await until(done);
    h.controller.abort();
    return { ...h, code: await run };
  }

  async function failsAtOnce(fake: ReturnType<typeof fakeNats>, extra: Partial<ForwardOptions> = {}) {
    const h = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(natsOptions(extra), { ...h.io, nats: fake.open })).toBe(1);
    expect(fake.calls).toHaveLength(1);
    expect(existsSync(cursorFile())).toBe(false);
    expect(fake.state.closed).toBe(1);
    return h.errors;
  }

  it("publishes one message per batch with the webhook body and its hash as the msg id, then checkpoints", async () => {
    const fake = fakeNats();
    const { code, errors } = await forwardTo(fake, [ev(1)], {}, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.state.opened).toEqual([NATS]);
    expect(fake.calls).toEqual([
      {
        subject: "aptos.deposits",
        headers: { "Nats-Msg-Id": createHash("sha256").update(BODY).digest("hex") },
        body: BODY,
      },
    ]);
    expect(readFileSync(cursorFile(), "utf8")).toBe("1\n");
    expect(fake.state.closed).toBe(1);
    expect(errors).toEqual([]);
  });

  it("adds a signature header that verifyWebhook accepts", async () => {
    const fake = fakeNats();
    await forwardTo(fake, [{ ...ev(1), data: { memo: "caf\u00e9" } }], { secret: "key" }, () => existsSync(cursorFile()));
    const { headers, body } = fake.calls[0]!;
    expect(Object.keys(headers)).toEqual(["Nats-Msg-Id", "x-streamd-signature"]);
    expect(await verifyWebhook(body, headers["x-streamd-signature"]!, "key")).toBe(true);
    expect(await verifyWebhook(body, headers["x-streamd-signature"]!, "other")).toBe(false);
  });

  it("writes no cursor until the PubAck arrives, and counts a duplicate PubAck as delivered", async () => {
    let release!: () => void;
    const fake = fakeNats(() => new Promise((resolve) => (release = () => resolve(ack(1, ',"duplicate":true')))));
    const h = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(natsOptions(), { ...h.io, nats: fake.open });
    await until(() => fake.calls.length === 1);
    await new Promise((r) => setTimeout(r, 20));
    expect(existsSync(cursorFile())).toBe(false);
    release();
    await until(() => existsSync(cursorFile()));
    h.controller.abort();
    expect(await run).toBe(0);
    expect(h.errors).toEqual([]);
  });

  it.each([
    ["a lost connection", async () => Promise.reject(new Error("NATS connection closed")), "NATS connection closed"],
    ["a stale connection", async () => Promise.reject(new Error("NATS -ERR 'Stale Connection'")), "NATS -ERR 'Stale Connection'"],
    [
      "a 503 JetStream error",
      async () => ({ data: '{"error":{"code":503,"err_code":10008,"description":"JetStream system temporarily unavailable"}}' }),
      "JetStream error 503 (10008): JetStream system temporarily unavailable",
    ],
  ])("retries %s, then delivers with the same msg id", async (_label, first, failure) => {
    const fake = fakeNats((n) => (n === 1 ? first() : Promise.resolve(ack(1))));
    const { code, errors } = await forwardTo(fake, [ev(1)], {}, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.calls).toHaveLength(2);
    expect(fake.calls[1]!.headers).toEqual(fake.calls[0]!.headers);
    expect(errors).toEqual([`streamd: delivery failed (attempt 1/4): ${failure}; retrying in 1ms`]);
  });

  it.each([
    [{ status: 503, description: "No Responders", data: "" }, "no responders on aptos.deposits: no JetStream stream captures it"],
    [
      { data: '{"error":{"code":400,"err_code":10060,"description":"expected stream does not match"}}' },
      "JetStream error 400 (10060): expected stream does not match",
    ],
    [{ data: "pong" }, "the reply on aptos.deposits is not a JetStream PubAck"],
    [{ data: '{"stream":"S"}' }, "the reply on aptos.deposits is not a JetStream PubAck"],
  ])("fails at once on the reply %j, exiting 1 with no cursor", async (reply, failure) => {
    const errors = await failsAtOnce(fakeNats(async () => reply));
    expect(errors).toEqual([`streamd: delivery failed: ${failure}`]);
  });

  it.each([
    ["NATS -ERR 'Authorization Violation'"],
    ["NATS -ERR 'Permissions Violation for Publish to \"aptos.deposits\"'"],
    ["NATS -ERR 'Maximum Payload Violation'"],
    ["the NATS server requires TLS, which this sink does not speak"],
    ["the NATS server does not support headers (NATS 2.2 or later)"],
  ])("fails at once on %s", async (text) => {
    const errors = await failsAtOnce(fakeNats(() => Promise.reject(new Error(text))));
    expect(errors).toEqual([`streamd: delivery failed: ${text}`]);
  });

  it("times out a hung publish, closing the connection, then retries", async () => {
    const fake = fakeNats((n) => (n === 1 ? new Promise(() => {}) : Promise.resolve(ack(1))));
    const { code, errors } = await forwardTo(fake, [ev(1)], { timeout: 20 }, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.calls).toHaveLength(2);
    expect(errors).toEqual(["streamd: delivery failed (attempt 1/4): publish timed out after 20ms; retrying in 1ms"]);
    expect(fake.state.closed).toBe(2);
  });

  it("abandons an in-flight publish on abort without advancing", async () => {
    writeFileSync(cursorFile(), "0\n");
    const fake = fakeNats(() => new Promise(() => {}));
    const h = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(natsOptions(), { ...h.io, nats: fake.open });
    await until(() => fake.calls.length === 1);
    h.controller.abort();
    expect(await run).toBe(0);
    expect(readFileSync(cursorFile(), "utf8")).toBe("0\n");
    expect(h.errors).toEqual([]);
    expect(fake.state.closed).toBe(1);
  });

  it("never prints the URL, its password or a token", async () => {
    const fake = fakeNats(() => Promise.reject(new Error(`NATS -ERR 'Authorization Violation' for ${NATS} with ${PASSWORD}`)));
    expect((await failsAtOnce(fake))[0]).toBe(
      "streamd: delivery failed: NATS -ERR 'Authorization Violation' for nats://streamd:***@127.0.0.1:4222 with ***",
    );
    const tokenUrl = `nats://${TOKEN}@127.0.0.1:4222`;
    const leaky = fakeNats(() => Promise.reject(new Error(`connect failed to ${tokenUrl} using ${TOKEN}`)));
    const h = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(natsOptions({ to: tokenUrl, retries: 0 }), { ...h.io, nats: leaky.open })).toBe(1);
    expect(h.errors).toEqual(["streamd: delivery failed: connect failed to nats://***@127.0.0.1:4222 using ***"]);
  });

  it("resumes from the cursor file", async () => {
    writeFileSync(cursorFile(), "1\n");
    const fake = fakeNats();
    await forwardTo(fake, [ev(1), ev(2)], { fromVersion: 1n }, () => readFileSync(cursorFile(), "utf8") === "2\n");
    expect(fake.calls).toHaveLength(1);
    expect(JSON.parse(fake.calls[0]!.body)).toEqual([
      { type: TYPE, data: { amount: "20" }, version: "2", sequenceNumber: "0", eventIndex: 0 },
    ]);
  });
});

describe("runForward to Kafka", () => {
  const PASSWORD = "pw-s3cret";
  const KAFKA = `kafka://streamd:${PASSWORD}@127.0.0.1:9092,b2:9092?sasl=plain`;
  const KEY = '["module",["0x1::coin::DepositEvent"]]';
  const BODY =
    '[{"type":"0x1::coin::DepositEvent","data":{"amount":"10"},"version":"1","sequenceNumber":"0","eventIndex":0}]';
  type Reply = (n: number) => Promise<void>;

  /** An error shaped like kafkajs's or librdkafka's, `type` naming the protocol error. */
  const kafkaError = (text: string, type?: string, extra: Record<string, unknown> = {}) =>
    Object.assign(new Error(text), type === undefined ? {} : { type }, extra);

  function fakeKafka(reply: Reply = async () => {}) {
    const calls: { topic: string; message: KafkaMessage }[] = [];
    const state = { closed: 0, opened: [] as [string, number][] };
    const client: KafkaLike = {
      send: (topic, message) => {
        calls.push({ topic, message });
        return reply(calls.length);
      },
      close: () => void state.closed++,
    };
    const open = async (url: string, timeout: number) => {
      state.opened.push([url, timeout]);
      return client;
    };
    return { calls, state, open };
  }

  const kafkaOptions = (extra: Partial<ForwardOptions> = {}) => options({ to: KAFKA, topic: "aptos.deposits", ...extra });

  async function forwardTo(fake: ReturnType<typeof fakeKafka>, events: StreamdEvent[], extra: Partial<ForwardOptions>, done: () => boolean) {
    const h = harness(new MemoryAdapter(events));
    const run = runForward(kafkaOptions(extra), { ...h.io, kafka: fake.open });
    await until(done);
    h.controller.abort();
    return { ...h, code: await run };
  }

  async function failsAtOnce(fake: ReturnType<typeof fakeKafka>) {
    const h = harness(new MemoryAdapter([ev(1)]));
    expect(await runForward(kafkaOptions(), { ...h.io, kafka: fake.open })).toBe(1);
    expect(fake.calls).toHaveLength(1);
    expect(existsSync(cursorFile())).toBe(false);
    expect(fake.state.closed).toBe(1);
    return h.errors;
  }

  it("produces one record per batch, the body as value and the descriptor as key, then checkpoints", async () => {
    const fake = fakeKafka();
    const { code, errors } = await forwardTo(fake, [ev(1)], {}, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.state.opened).toEqual([[KAFKA, 2000]]);
    expect(fake.calls).toEqual([{ topic: "aptos.deposits", message: { key: KEY, value: BODY, headers: {} } }]);
    expect(readFileSync(cursorFile(), "utf8")).toBe("1\n");
    expect(fake.state.closed).toBe(1);
    expect(errors).toEqual([]);
  });

  it("adds a signature header that verifyWebhook accepts, and keeps the key across batches", async () => {
    const fake = fakeKafka();
    await forwardTo(fake, [{ ...ev(1), data: { memo: "café" } }, ev(2)], { secret: "key", batchSize: 1 }, () =>
      existsSync(cursorFile()),
    );
    expect(fake.calls.map((c) => c.message.key)).toEqual([KEY, KEY]);
    const { headers, value } = fake.calls[0]!.message;
    expect(Object.keys(headers)).toEqual(["x-streamd-signature"]);
    expect(await verifyWebhook(value, headers["x-streamd-signature"]!, "key")).toBe(true);
    expect(await verifyWebhook(value, headers["x-streamd-signature"]!, "other")).toBe(false);
  });

  it("writes no cursor until the send resolves", async () => {
    let release!: () => void;
    const fake = fakeKafka(() => new Promise((resolve) => (release = resolve)));
    const h = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(kafkaOptions(), { ...h.io, kafka: fake.open });
    await until(() => fake.calls.length === 1);
    await new Promise((r) => setTimeout(r, 20));
    expect(existsSync(cursorFile())).toBe(false);
    release();
    await until(() => existsSync(cursorFile()));
    h.controller.abort();
    expect(await run).toBe(0);
    expect(h.errors).toEqual([]);
  });

  it.each([
    ["a connection error", kafkaError("Connection error: connect ECONNREFUSED 127.0.0.1:9092"), "Connection error: connect ECONNREFUSED 127.0.0.1:9092"],
    [
      "too few in-sync replicas",
      kafkaError("Messages are written to the log, but to fewer in-sync replicas than required", "NOT_ENOUGH_REPLICAS_AFTER_APPEND"),
      "Messages are written to the log, but to fewer in-sync replicas than required (NOT_ENOUGH_REPLICAS_AFTER_APPEND)",
    ],
    ["a leader election", kafkaError("Broker: Leader not available", "ERR_LEADER_NOT_AVAILABLE"), "Broker: Leader not available (LEADER_NOT_AVAILABLE)"],
    ["a request timeout", kafkaError("Request timed out", "REQUEST_TIMED_OUT"), "Request timed out (REQUEST_TIMED_OUT)"],
  ])("retries %s, then delivers the same record", async (_label, first, failure) => {
    const fake = fakeKafka((n) => (n === 1 ? Promise.reject(first) : Promise.resolve()));
    const { code, errors } = await forwardTo(fake, [ev(1)], {}, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.calls).toHaveLength(2);
    expect(fake.calls[1]).toEqual(fake.calls[0]!);
    expect(errors).toEqual([`streamd: delivery failed (attempt 1/4): ${failure}; retrying in 1ms`]);
  });

  it.each([
    [kafkaError("This server does not host this topic-partition", "UNKNOWN_TOPIC_OR_PARTITION"), "This server does not host this topic-partition (UNKNOWN_TOPIC_OR_PARTITION)"],
    [
      kafkaError("This server does not host this topic-partition", undefined, {
        name: "KafkaJSNumberOfRetriesExceeded",
        cause: kafkaError("This server does not host this topic-partition", "UNKNOWN_TOPIC_OR_PARTITION"),
      }),
      "This server does not host this topic-partition (UNKNOWN_TOPIC_OR_PARTITION)",
    ],
    [kafkaError("Local: Unknown topic", "ERR__UNKNOWN_TOPIC"), "Local: Unknown topic (UNKNOWN_TOPIC)"],
    [
      kafkaError("Broker: Topic authorization failed", "ERR_UNKNOWN", {
        cause: { cause: kafkaError("Broker: Topic authorization failed", "ERR_TOPIC_AUTHORIZATION_FAILED") },
      }),
      "Broker: Topic authorization failed (TOPIC_AUTHORIZATION_FAILED)",
    ],
    [kafkaError("Not authorized to access cluster", "CLUSTER_AUTHORIZATION_FAILED"), "Not authorized to access cluster (CLUSTER_AUTHORIZATION_FAILED)"],
    [kafkaError("Broker does not support InitProducerId", undefined, { name: "KafkaJSServerDoesNotSupportApiKey" }), "Broker does not support InitProducerId"],
    [kafkaError("Broker: Unknown topic or partition", "ERR_UNKNOWN_TOPIC_OR_PART"), "Broker: Unknown topic or partition (UNKNOWN_TOPIC_OR_PART)"],
    [kafkaError("Not authorized to access topics: [Topic authorization failed]", "TOPIC_AUTHORIZATION_FAILED"), "Not authorized to access topics: [Topic authorization failed] (TOPIC_AUTHORIZATION_FAILED)"],
    [kafkaError("The request included a message larger than the max message size the server will accept", "MESSAGE_TOO_LARGE"), "The request included a message larger than the max message size the server will accept (MESSAGE_TOO_LARGE)"],
    [kafkaError("Broker: Message size too large", "ERR_MSG_SIZE_TOO_LARGE"), "Broker: Message size too large (MSG_SIZE_TOO_LARGE)"],
    [kafkaError("SASL PLAIN authentication failed: Authentication failed", undefined, { name: "KafkaJSSASLAuthenticationError" }), "SASL PLAIN authentication failed: Authentication failed"],
  ])("fails at once on %p, exiting 1 with no cursor", async (err, failure) => {
    const errors = await failsAtOnce(fakeKafka(() => Promise.reject(err)));
    expect(errors).toEqual([`streamd: delivery failed: ${failure}`]);
  });

  it("times out a hung send, closing the producer, then retries", async () => {
    const fake = fakeKafka((n) => (n === 1 ? new Promise(() => {}) : Promise.resolve()));
    const { code, errors } = await forwardTo(fake, [ev(1)], { timeout: 20 }, () => existsSync(cursorFile()));
    expect(code).toBe(0);
    expect(fake.calls).toHaveLength(2);
    expect(errors).toEqual(["streamd: delivery failed (attempt 1/4): send timed out after 20ms; retrying in 1ms"]);
    expect(fake.state.closed).toBe(2);
  });

  it("abandons an in-flight send on abort without advancing", async () => {
    writeFileSync(cursorFile(), "0\n");
    const fake = fakeKafka(() => new Promise(() => {}));
    const h = harness(new MemoryAdapter([ev(1)]));
    const run = runForward(kafkaOptions(), { ...h.io, kafka: fake.open });
    await until(() => fake.calls.length === 1);
    h.controller.abort();
    expect(await run).toBe(0);
    expect(readFileSync(cursorFile(), "utf8")).toBe("0\n");
    expect(h.errors).toEqual([]);
    expect(fake.state.closed).toBe(1);
  });

  it("exits 1 when the client cannot be opened, naming the fix", async () => {
    const h = harness(new MemoryAdapter([ev(1)]));
    const open = () => Promise.reject(new Error(`--to kafka:// needs a Kafka client installed for ${KAFKA}`));
    expect(await runForward(kafkaOptions(), { ...h.io, kafka: open })).toBe(1);
    expect(h.errors).toEqual(["streamd: cannot open the Kafka client: --to kafka:// needs a Kafka client installed for the URL"]);
    expect(h.errors.join()).not.toContain(PASSWORD);
  });

  it("never prints the URL or its password", async () => {
    const fake = fakeKafka(() => Promise.reject(kafkaError(`SASL failed for ${KAFKA} as streamd:${PASSWORD} (${encodeURIComponent(PASSWORD)})`, "SASL_AUTHENTICATION_FAILED")));
    expect((await failsAtOnce(fake))[0]).toBe("streamd: delivery failed: SASL failed for the URL as streamd:*** (***) (SASL_AUTHENTICATION_FAILED)");
  });

  it("resumes from the cursor file", async () => {
    writeFileSync(cursorFile(), "1\n");
    const fake = fakeKafka();
    await forwardTo(fake, [ev(1), ev(2)], { fromVersion: 1n }, () => readFileSync(cursorFile(), "utf8") === "2\n");
    expect(fake.calls).toHaveLength(1);
    expect(JSON.parse(fake.calls[0]!.message.value)).toEqual([
      { type: TYPE, data: { amount: "20" }, version: "2", sequenceNumber: "0", eventIndex: 0 },
    ]);
  });
});

describe("runForward replay speed", () => {
  /** An event `ms` of chain time after the first. */
  const at = (version: number, ms: number): StreamdEvent => ({ ...ev(version), timestamp: 1_700_000_000_000_000n + BigInt(ms) * 1000n });
  const EVENTS = [at(1, 0), at(2, 0), at(3, 0), at(4, 4000), at(5, 6000)];

  it("sends one delivery per event time, split by batch size, spaced by chain time over the speed", async () => {
    const times: number[] = [];
    handler = () => (times.push(performance.now()), new Response("ok"));
    const h = harness(new MemoryAdapter(EVENTS));
    expect(await runForward(options({ fromVersion: 0n, toVersion: 5n, replaySpeed: 20, batchSize: 2 }), h.io)).toBe(0);
    expect(received.map(versions)).toEqual([["1", "2"], ["3"], ["4"], ["5"]]);
    expect(times[2]! - times[1]!).toBeGreaterThan(150);
    expect(times[3]! - times[2]!).toBeGreaterThan(70);
    expect(times[3]! - times[0]!).toBeLessThan(2000);
    expect(h.errors).toEqual([]);
  });

  it("catches up after a slow delivery instead of adding it to the pace", async () => {
    const times: number[] = [];
    handler = async (_r, n) => {
      times.push(performance.now());
      if (n === 1) await Bun.sleep(150);
      return new Response("ok");
    };
    const events = [at(1, 0), at(2, 1000), at(3, 2000), at(4, 3000)];
    expect(await runForward(options({ fromVersion: 0n, toVersion: 4n, replaySpeed: 10 }), harness(new MemoryAdapter(events)).io)).toBe(0);
    expect(times).toHaveLength(4);
    // 300 ms of schedule; adding the 150 ms would make it 450.
    expect(times[3]! - times[0]!).toBeGreaterThan(280);
    expect(times[2]! - times[1]!).toBeLessThan(90);
  });

  it("does not wait for events without a time", async () => {
    const h = harness(new MemoryAdapter([1, 2, 3].map(ev)));
    expect(await runForward(options({ fromVersion: 0n, toVersion: 3n, replaySpeed: 0.001 }), h.io)).toBe(0);
    expect(received.map(versions)).toEqual([["1", "2", "3"]]);
  });

  it("ends a wait on an interrupt, leaving the cursor before the undelivered page", async () => {
    const adapter = new MemoryAdapter(EVENTS);
    const range = { fromVersion: 0n, toVersion: 5n, batchSize: 3 };
    const h = harness(adapter);
    const run = runForward(options({ ...range, replaySpeed: 0.01 }), h.io);
    await until(() => received.length === 1 && existsSync(cursorFile()));
    h.controller.abort();
    expect(await run).toBe(0);
    expect(h.errors).toEqual([]);
    expect(await runForward(options({ ...range, replaySpeed: 1000 }), harness(adapter).io)).toBe(0);
    expect(received.map(versions)).toEqual([["1", "2", "3"], ["4"], ["5"]]);
  });
});
