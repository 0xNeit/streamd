import { describe, expect, it } from "bun:test";
import { MemoryAdapter, StreamdClient } from "@streamd/core";
import type { StreamdEvent } from "@streamd/core";
import type { CountOptions } from "../src/args.js";
import { runCount } from "../src/count.js";

const TYPE = "0x1::m::E";
const BIG = "18446744073709551615";
const ev = (version: number, data: object): StreamdEvent => ({ type: TYPE, data, version: BigInt(version), sequenceNumber: 0n, eventIndex: 0 });

async function run(events: StreamdEvent[], extra: Partial<CountOptions> = {}, signal = new AbortController().signal) {
  const client = new StreamdClient({ adapter: new MemoryAdapter(events) });
  const lines: string[] = [];
  const errors: string[] = [];
  const code = await runCount(
    { network: "mainnet", descriptor: { kind: "module", eventType: TYPE }, fromVersion: 0n, toVersion: "head", ...extra },
    { client, write: (l) => void lines.push(l), error: (m) => void errors.push(m), signal },
  );
  client.destroy();
  return { code, rows: lines.map((l) => JSON.parse(l) as unknown), errors };
}

const events = [
  ev(1, { to: "b", n: BIG }),
  ev(2, { to: "a", n: BIG }),
  ev(3, { to: "a", n: "1" }),
  ev(4, { to: "c", n: 5 }),
  ev(5, { to: "b" }),
  ev(6, { n: "2" }),
];

describe("runCount", () => {
  it("counts a range, and sums past 2^64, a missing field adding nothing", async () => {
    expect(await run(events)).toEqual({ code: 0, rows: [{ count: "6" }], errors: [] });
    expect((await run(events, { sum: "n" })).rows).toEqual([{ count: "6", sum: "36893488147419103238" }]);
    expect((await run(events, { fromVersion: 2n, toVersion: 3n })).rows).toEqual([{ count: "2" }]);
  });

  it("prints zero for an empty range, and no rows when grouped", async () => {
    expect((await run([], { sum: "n" })).rows).toEqual([{ count: "0", sum: "0" }]);
    expect(await run([], { groupBy: "to" })).toEqual({ code: 0, rows: [], errors: [] });
  });

  it("groups by a field, largest first and ties by name, reporting events in no group", async () => {
    const grouped = await run(events, { groupBy: "to" });
    expect(grouped.rows).toEqual([{ group: "a", count: "2" }, { group: "b", count: "2" }, { group: "c", count: "1" }]);
    expect(grouped.errors).toEqual(['streamd: 1 event(s) without "to" are in no group']);
    expect((await run(events, { groupBy: "to", sum: "n" })).rows).toEqual([
      { group: "a", count: "2", sum: "18446744073709551616" },
      { group: "b", count: "2", sum: BIG },
      { group: "c", count: "1", sum: "5" },
    ]);
  });

  it("applies the filter flags first", async () => {
    const filter = { senders: [], functions: [], where: [{ path: "n", op: ">=", value: 5n }] } as never;
    expect((await run(events, { filter })).rows).toEqual([{ count: "3" }]);
  });

  it("fails rather than print a wrong total for a field that is not an integer", async () => {
    const { code, rows, errors } = await run([ev(1, { n: "1" }), ev(2, { n: "x" })], { sum: "n" });
    expect({ code, rows }).toEqual({ code: 1, rows: [] });
    expect(errors.join()).toContain('field "n" is not an integer');
  });

  it("prints nothing when interrupted", async () => {
    const controller = new AbortController();
    controller.abort();
    expect(await run(events, {}, controller.signal)).toEqual({ code: 130, rows: [], errors: [] });
  });

  it("stays fast over many groups", async () => {
    const many = Array.from({ length: 20_000 }, (_, i) => ev(i + 1, { to: `k${i}` }));
    const started = performance.now();
    expect((await run(many, { groupBy: "to" })).rows).toHaveLength(20_000);
    expect(performance.now() - started).toBeLessThan(5000);
  });
});
