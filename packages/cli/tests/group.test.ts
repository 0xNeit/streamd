import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { MemoryAdapter, StreamdClient, parseEvent } from "@streamd/core";
import type { EventDescriptor, StreamdEvent } from "@streamd/core";
import type { TailOptions } from "../src/args.js";
import { formatEvent } from "../src/format.js";
import { runGrouped } from "../src/group.js";

const A = "0x1::m::A";
const B = "0x1::m::B";
const ev = (version: number, eventIndex: number, type = A): StreamdEvent => ({
  type,
  data: { n: String(version * 10 + eventIndex) },
  version: BigInt(version),
  sequenceNumber: 0n,
  eventIndex,
  transactionHash: `0x${version}`,
  sender: "0x5",
  timestamp: BigInt(version) * 1000n,
});
const events = [ev(1, 0), ev(1, 1, B), ev(1, 2), ev(2, 0, B), ev(3, 0), ev(3, 1)];
const module = (eventType: string) => ({ kind: "module", eventType }) as EventDescriptor;

let dir: string;
beforeEach(() => void (dir = mkdtempSync(join(tmpdir(), "streamd-group-"))));
afterEach(() => rmSync(dir, { recursive: true, force: true }));

interface Line {
  version: string;
  transactionHash: string;
  sender: string;
  timestamp: string;
  events: { eventIndex: number }[];
}

async function run(byTransaction: EventDescriptor[], extra: Partial<TailOptions> & { toVersion?: bigint | "head"; order?: "asc" | "desc" } = {}, adapter = new MemoryAdapter(events)) {
  const client = new StreamdClient({ adapter });
  const lines: string[] = [];
  const errors: string[] = [];
  const options = { network: "mainnet" as const, descriptor: byTransaction[0]!, byTransaction, fromVersion: 0n, pollInterval: 1, ...extra };
  const code = await runGrouped(options, { client, write: (l) => void lines.push(l), error: (m) => void errors.push(m), signal: new AbortController().signal });
  client.destroy();
  const parsed = lines.map((l) => JSON.parse(l) as Line);
  return { code, errors, parsed, shape: parsed.map((g) => [g.version, ...g.events.map((e) => e.eventIndex)]) };
}

describe("runGrouped", () => {
  const whole = [["1", 0, 1, 2], ["2", 0], ["3", 0, 1]];

  it("prints one line per transaction over a range, each event as tail prints it", async () => {
    const { code, parsed, shape } = await run([module(A)], { toVersion: "head", order: "asc" });
    expect(code).toBe(0);
    expect(shape).toEqual([["1", 0, 2], ["3", 0, 1]]);
    expect(parsed[0]).toMatchObject({ transactionHash: "0x1", sender: "0x5", timestamp: "1000" });
    const printed = parsed.flatMap((g) => g.events.map((e) => formatEvent(parseEvent(JSON.stringify(e)))));
    expect(printed).toEqual(events.filter((e) => e.type === A).map(formatEvent));
  });

  it("merges descriptors, followed and over a range, counting --limit in transactions", async () => {
    expect((await run([module(A), module(B)], { toVersion: "head", order: "asc" })).shape).toEqual(whole);
    expect((await run([module(A), module(B)], { limit: 2 })).shape).toEqual(whole.slice(0, 2));
    expect((await run([module(A), module(B)], { toVersion: "head", order: "desc", limit: 1 })).shape).toEqual(whole.slice(2));
  });

  it("applies filters per event, leaving out a transaction with no match", async () => {
    const { shape } = await run([module(A)], { toVersion: "head", order: "asc", filter: { senders: [], functions: [], where: [{ path: "n", op: ">=", value: 12n }] } as never });
    expect(shape).toEqual([["1", 2], ["3", 0, 1]]);
  });

  it("resumes from its cursor file after a stop between pages", async () => {
    const cursorFile = join(dir, "cursor");
    const adapter = new MemoryAdapter(events);
    const client = new StreamdClient({ adapter });
    const lines: string[] = [];
    const controller = new AbortController();
    const first = runGrouped(
      { network: "mainnet", descriptor: module(A), byTransaction: [module(A)], fromVersion: 0n, pollInterval: 1, cursorFile },
      { client, write: (l) => void lines.push(l), error: () => {}, signal: controller.signal },
    );
    const deadline = Date.now() + 3000;
    while (lines.length < 2 && Date.now() < deadline) await Bun.sleep(2);
    await Bun.sleep(10);
    controller.abort();
    expect(await first).toBe(0);
    client.destroy();
    expect(readFileSync(cursorFile, "utf8")).not.toBe("");
    adapter.push(ev(9, 0), ev(9, 1));
    expect((await run([module(A)], { cursorFile, limit: 1 }, adapter)).shape).toEqual([["9", 0, 1]]);
  });

  it("refuses a cursor file a plain tail saved, leaving it alone", async () => {
    const cursorFile = join(dir, "cursor");
    writeFileSync(cursorFile, 'streamd-tail:{"v":"1"}');
    const { code, errors, parsed } = await run([module(A)], { cursorFile });
    expect({ code, parsed }).toEqual({ code: 1, parsed: [] });
    expect(errors.join()).toContain("was saved by tail without --by-transaction");
    expect(readFileSync(cursorFile, "utf8")).toBe('streamd-tail:{"v":"1"}');
  });
});
