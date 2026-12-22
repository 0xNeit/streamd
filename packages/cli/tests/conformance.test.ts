import { describe, expect, it } from "bun:test";
import { MemoryAdapter } from "@streamd/core";
import type { EventAdapter, StreamdEvent } from "@streamd/core";
import type { ConformanceOptions } from "../src/args.js";
import { runConformance } from "../src/conformance.js";

const TYPE = "0x1::coin::DepositEvent";
const ev = (v: number): StreamdEvent => ({ type: TYPE, data: {}, version: BigInt(v), sequenceNumber: 0n, eventIndex: 0 });
const memory = new MemoryAdapter([1, 2, 3, 4].map(ev));

async function run(adapter: EventAdapter, extra: Partial<ConformanceOptions> = {}) {
  const lines: Record<string, unknown>[] = [];
  const errors: string[] = [];
  const code = await runConformance(
    { descriptor: { kind: "module", eventType: [TYPE] }, network: "mainnet", fromVersion: 1n, ...extra },
    { adapter, write: (l) => void lines.push(JSON.parse(l)), error: (m) => void errors.push(m) },
  );
  return { code, errors, rules: lines.slice(0, -1), summary: lines.at(-1) };
}

describe("runConformance", () => {
  it("prints each rule and a summary, and exits 0 when none failed", async () => {
    const { code, rules, summary } = await run(memory, { limit: 2, maxPages: 2 });
    expect(code).toBe(0);
    expect(rules).toContainEqual({ kind: "rule", rule: "order", status: "pass" });
    expect(rules).toContainEqual({ kind: "rule", rule: "view", status: "skip", message: expect.any(String) });
    expect(summary).toMatchObject({ kind: "summary", ok: true, fail: 0, pagesFetched: 2 });
  });

  it("exits 1 naming the broken rule", async () => {
    const broken: EventAdapter = {
      fetchEvents: async (d, o) => {
        const page = await memory.fetchEvents(d, o);
        return { ...page, events: [...page.events].reverse() };
      },
    };
    const { code, rules, summary } = await run(broken);
    expect(code).toBe(1);
    expect(rules).toContainEqual({ kind: "rule", rule: "order", status: "fail", message: expect.any(String) });
    expect(summary).toMatchObject({ ok: false });
  });

  it("exits 1 when the source cannot be read", async () => {
    const { code, rules } = await run({ fetchEvents: () => Promise.reject(new Error("unreachable")) });
    expect(code).toBe(1);
    expect(rules).toContainEqual({ kind: "rule", rule: "fetch", status: "fail", message: expect.stringContaining("unreachable") });
  });

  it("reports a check that rejects", async () => {
    const { code, errors, summary } = await run(memory, { limit: 0 });
    expect(code).toBe(1);
    expect(errors).toHaveLength(1);
    expect(summary).toBeUndefined();
  });
});
