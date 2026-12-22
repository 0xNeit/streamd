import { describe, expect, it } from "bun:test";
import { MemoryAdapter, StreamdClient } from "@streamd/core";
import type { StreamdEvent } from "@streamd/core";
import { runQuery } from "../src/query.js";
import { runTail } from "../src/tail.js";
import { runTransfers } from "../src/transfers.js";
import type { TransfersIO } from "../src/transfers.js";
import { runWatch } from "../src/watch.js";

const TYPE = "0x1::coin::DepositEvent";
const LONG = `0x${"a".padStart(64, "0")}`;
const event: StreamdEvent = { type: TYPE, data: {}, version: 1n, sequenceNumber: 0n, eventIndex: 0, sender: LONG };

/** A client whose senders all have one name, as `AptosClient` and `SuiClient` serve them. */
class NamedClient extends StreamdClient {
  constructor() {
    super({ adapter: new MemoryAdapter([event]) });
    this.names.serve(async () => "alice.apt");
  }
}

describe("withNames on the read commands", () => {
  const descriptor = { kind: "module", eventType: TYPE } as const;
  const run = async (command: "tail" | "query" | "watch" | "transfers", withNames: boolean) => {
    const client = new NamedClient();
    const lines: string[] = [];
    const io = { client, write: (l: string) => void lines.push(l), error: (m: string) => void lines.push(m), signal: new AbortController().signal };
    const base = { network: "mainnet" as const, fromVersion: 0n, ...(withNames && { withNames: true as const }) };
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
    expect(code).toBe(0);
    expect(lines).toHaveLength(1);
    return (JSON.parse(lines[0]!) as { senderName?: string }).senderName;
  };

  it.each(["tail", "query", "watch", "transfers"] as const)("%s prints senderName only when asked", async (command) => {
    expect(await run(command, true)).toBe("alice.apt");
    expect(await run(command, false)).toBeUndefined();
  });
});
