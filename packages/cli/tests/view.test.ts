import { describe, expect, it } from "bun:test";
import { MemoryAdapter, StreamdClient } from "@streamd/core";
import type { StreamdEvent, ViewRequest } from "@streamd/core";
import { runQuery } from "../src/query.js";
import { runTail } from "../src/tail.js";
import { runTransfers } from "../src/transfers.js";
import type { TransfersIO } from "../src/transfers.js";
import { parseView, viewRequest } from "../src/view.js";
import { runWatch } from "../src/watch.js";

const TYPE = "0x1::coin::DepositEvent";
const LONG = `0x${"a".padStart(64, "0")}`;
const FN = "0x1::coin::balance";
const ev = (version: number, data: object): StreamdEvent => ({ type: TYPE, data, version: BigInt(version), sequenceNumber: 0n, eventIndex: 0, sender: LONG });
const args = (...arg: string[]) => viewRequest(parseView({ view: FN, arg })!)(ev(1, { store: "0x5", legs: [{ n: "7" }], amount: 9n, on: false })).functionArguments;

describe("parseView arguments", () => {
  it("reads fields and the sender from the event", () => {
    expect(args("field:store", "sender", "field:legs.0.n", "field:amount", "field:on")).toEqual(["0x5", LONG, "7", 9n, false]);
  });

  it("writes literals in the node's JSON form", () => {
    expect(args("address:0x1", "bool:false", "u8:255", "u32:4294967295", "u64:007", `u256:${2n ** 256n - 1n}`, "string:a:b", "string:", "hex:0x00ff")).toEqual([
      `0x${"1".padStart(64, "0")}`, false, 255, 4294967295, "7", String(2n ** 256n - 1n), "a:b", "", "0x00ff",
    ]);
  });

  it.each(["u8:256", "u8:-1", "u64:", `u64:${2n ** 64n}`, `u256:${2n ** 256n}`, "u256:" + "9".repeat(100_000), "u7:1", "address:0xzz", "bool:yes", "hex:0x0", "field:", "field:a..b", "plain", "vector:1"])(
    "refuses %.20s",
    (arg) => {
      expect(() => parseView({ view: FN, arg: [arg] })).toThrow(/^--arg /);
    },
  );

  it("names the event and field when an event lacks one, inherited names included", () => {
    expect(() => args("field:nope")).toThrow('event 1:0 has no data field "nope"');
    expect(() => args("field:constructor")).toThrow('no data field "constructor"');
  });
});

describe("--view on the read commands", () => {
  const descriptor = { kind: "module", eventType: TYPE } as const;
  const run = async (command: "tail" | "query" | "watch" | "transfers", events: StreamdEvent[]) => {
    const seen: [ViewRequest, bigint | undefined][] = [];
    const adapter = Object.assign(new MemoryAdapter(events), {
      view: async (request: ViewRequest, version?: bigint): Promise<unknown[]> => (seen.push([request, version]), ["42"]),
    });
    const client = new StreamdClient({ adapter });
    const lines: string[] = [];
    const errors: string[] = [];
    const io = { client, write: (l: string) => void lines.push(l), error: (m: string) => void errors.push(m), signal: new AbortController().signal };
    const base = { network: "mainnet" as const, fromVersion: 0n, view: parseView({ view: FN, arg: ["field:store"] })! };
    const code =
      command === "tail"
        ? await runTail({ ...base, descriptor, limit: 1 }, io)
        : command === "query"
          ? await runQuery({ ...base, descriptor, toVersion: "head", order: "asc" }, io)
          : command === "watch"
            ? await runWatch({ ...base, addresses: [LONG], limit: 1 }, io)
            : await runTransfers({ ...base, toVersion: "head", order: "asc" }, {
                ...io,
                client: { transfers: () => { throw new Error("not followed"); }, getTransfers: (filter: object) => client.getEvents(descriptor, filter) } as unknown as TransfersIO["client"],
              });
    client.destroy();
    return { code, seen, errors, states: lines.map((l) => (JSON.parse(l) as { state?: unknown }).state) };
  };

  it.each(["tail", "query", "watch", "transfers"] as const)("%s adds the result at the event's version", async (command) => {
    const { code, seen, states } = await run(command, [ev(3, { store: "0x5" })]);
    expect(code).toBe(0);
    expect(states).toEqual([["42"]]);
    expect(seen).toEqual([[{ function: FN, typeArguments: [], functionArguments: ["0x5"] }, 3n]]);
  });

  it("a missing field ends a query, and is reported and skipped by a follow", async () => {
    const events = [ev(1, {}), ev(2, { store: "0x5" })];
    const query = await run("query", events);
    expect(query.code).toBe(1);
    expect(query.errors.join()).toContain('event 1:0 has no data field "store"');
    const tail = await run("tail", events);
    expect(tail).toMatchObject({ code: 0, states: [["42"]] });
    expect(tail.errors.join()).toContain('event 1:0 has no data field "store"');
  });
});
