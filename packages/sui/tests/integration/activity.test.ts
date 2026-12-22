import { describe, expect, it } from "bun:test";
import { SuiGrpcClient } from "@mysten/sui/grpc";
import { eventId } from "@streamd/core";
import { SuiAdapter, SuiClient, networks } from "../../src/index.js";

/** Hits Sui mainnet; skipped unless `STREAMD_INTEGRATION=1`. */
const enabled = process.env.STREAMD_INTEGRATION === "1";

describe.skipIf(!enabled)("SuiClient activity (mainnet)", () => {
  it("agrees with the transfers and the received events of the same address and range", async () => {
    const grpc = new SuiGrpcClient(networks.mainnet);
    using sui = new SuiClient({ sui: grpc });
    const toVersion = await new SuiAdapter(grpc).getHeadVersion();
    const fromVersion = toVersion - 600n;
    const sent = new Map<string, Set<bigint>>();
    for (const r of await sui.getTransfers({ fromVersion, toVersion })) {
      sent.set(r.sender!, (sent.get(r.sender!) ?? new Set()).add(r.version));
    }
    const [address] = [...sent].sort((a, b) => b[1].size - a[1].size)[0]!;
    const range = { fromVersion, toVersion };
    const [records, transfers, events] = await Promise.all([
      sui.getActivity(address, range),
      sui.getTransfers({ ...range, account: address }),
      sui.getEvents({ kind: "account", accountAddress: address, received: true }, range),
    ]);
    expect(records.length).toBeGreaterThanOrEqual(sent.get(address)!.size);
    expect(records.flatMap((r) => r.data.transfers)).toEqual(transfers.map((t) => t.data));
    expect(records.flatMap((r) => r.data.events.map(eventId))).toEqual(events.map(eventId));
    expect(new Set(records.map((r) => r.version)).size).toBe(records.length);
  }, 60_000);
});
