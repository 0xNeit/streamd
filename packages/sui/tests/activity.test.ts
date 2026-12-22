import { describe, expect, it } from "bun:test";
import type { SuiGrpcClient } from "@mysten/sui/grpc";
import { SuiClient } from "../src/index.js";
import type { SuiActivity } from "../src/index.js";
import type { StreamdEvent } from "@streamd/core";
import { LONG, fakeLedger, fakeNames, ptb, withTransfers, type FakeListed } from "./helpers.js";

const SUI = `${LONG("2")}::sui::SUI`;
const USDC = `${LONG("dba")}::usdc::USDC`;
const SWAP = `${LONG("abc")}::pool::Swapped`;
const [ALICE, BOB, CAROL] = [LONG("a11ce"), LONG("b0b"), LONG("ca401")];
const swap = { package: "0xabc", module: "pool", function: "swap", typeArguments: [], arguments: [] };
const SIZES = [1, 3, 2, 4];

// Versions: checkpoint 1 starts at 1, 2 at 4, 3 at 6.
const LISTED: FakeListed[] = [
  // Bob pays Alice: no events.
  { cp: 1n, ti: 0n, sender: BOB, gas: 2n, changes: [[BOB, SUI, -12n], [ALICE, SUI, 10n]] },
  // Alice swaps SUI for USDC, one call, two events.
  { cp: 1n, ti: 2n, sender: ALICE, gas: 1n, typed: [{ type: SWAP, pkg: LONG("abc"), module: "pool" }, { type: SWAP }], ptb: ptb([swap]), changes: [[ALICE, SUI, -6n], [ALICE, USDC, 7n]] },
  // Not Alice's.
  { cp: 2n, ti: 0n, sender: BOB, changes: [[BOB, SUI, -1n], [CAROL, SUI, 1n]] },
  // Alice only pays gas.
  { cp: 3n, ti: 1n, sender: ALICE, gas: 3n, changes: [[ALICE, SUI, -3n]] },
];

function setup(extra: object = {}) {
  const wired = withTransfers(fakeLedger(SIZES, []).client, SIZES, LISTED, undefined, new Map([[SUI, { symbol: "SUI", decimals: 9 }]]));
  return { sui: new SuiClient({ sui: { ...wired.client, ...extra } as unknown as SuiGrpcClient }), calls: wired.calls };
}

describe("SuiClient activity", () => {
  it("delivers one record per transaction, eventless transfers and gas-only ones included", async () => {
    const { sui, calls } = setup();
    const records = await sui.getActivity("0xa11ce", { fromVersion: 0n });
    expect(records.map((r) => [r.version, r.eventIndex, r.data.direction])).toEqual([[1n, 0, "received"], [3n, 0, "sent"], [7n, 0, "sent"]]);
    const [paid, swapped, idle] = records;
    expect(paid).toEqual({
      type: `${LONG("2")}::tx_context::TxContext`,
      version: 1n,
      sequenceNumber: 0n,
      eventIndex: 0,
      transactionHash: "D1t0",
      timestamp: 1_700_000_001_000_000n,
      sender: BOB,
      data: { direction: "received", transfers: [{ asset: SUI, amount: 10n, from: BOB, to: ALICE }], balanceChanges: [{ asset: SUI, delta: 10n }], events: [] },
    });
    expect(swapped!.entryFunction?.function).toBe(`${LONG("abc")}::pool::swap`);
    expect(swapped!.data.events.map((e) => [e.type, e.version, e.eventIndex, e.transactionHash])).toEqual([[SWAP, 3n, 0, "D1t2"], [SWAP, 3n, 1, "D1t2"]]);
    expect(swapped!.data.balanceChanges).toEqual([{ asset: SUI, delta: -5n }, { asset: USDC, delta: 7n }]);
    expect(idle!.data).toEqual({ direction: "sent", transfers: [], balanceChanges: [], events: [] });
    expect(calls.list).toHaveLength(1);
    expect(calls.coins).toEqual([]);
  });

  it("applies the range, order, limit and where to records", async () => {
    const { sui } = setup();
    const versions = async (filter: object) => (await sui.getActivity(ALICE, { fromVersion: 0n, ...filter })).map((r) => r.version);
    expect(await versions({ limit: 2 })).toEqual([1n, 3n]);
    expect(await versions({ fromVersion: 2n, toVersion: 3n })).toEqual([3n]);
    expect(await versions({ orderBy: "desc", limit: 1 })).toEqual([7n]);
    expect(await versions({ where: (e: StreamdEvent) => (e.data as SuiActivity).direction === "received" })).toEqual([1n]);
  });

  it("adds coin details, and names for the address, sender and counterparties", async () => {
    const { nameService } = fakeNames({ "alice.sui": ALICE, "bob.sui": BOB }, { [BOB]: "bob.sui" });
    const { sui, calls } = setup({ nameService });
    const [paid, swapped] = await sui.getActivity("alice.sui", { fromVersion: 0n, withAssetInfo: true, withNames: true });
    expect(paid!.data.transfers).toEqual([{ asset: SUI, amount: 10n, from: BOB, to: ALICE, symbol: "SUI", decimals: 9 }]);
    expect(paid!.data.balanceChanges).toEqual([{ asset: SUI, delta: 10n }]);
    expect(paid!.data.names).toEqual({ [ALICE]: null, [BOB]: "bob.sui" });
    expect(paid!.senderName).toBe("bob.sui");
    expect(swapped!.data.names).toEqual({ [ALICE]: null });
    expect(calls.coins.sort()).toEqual([SUI, USDC].sort());
  });

  it("follows live a transaction at a time, and refuses a malformed address at the call", async () => {
    const { sui } = setup();
    const seen: bigint[] = [];
    const sub = sui.activity(ALICE, (r) => void seen.push(r.version), { fromVersion: 0n, pollInterval: 5, batchSize: 1 });
    await sub.caughtUp;
    sub.unsubscribe();
    expect(seen).toEqual([1n, 3n, 7n]);
    expect(() => sui.activity("0xzz", () => {})).toThrow();
    await expect(sui.getActivity("0xzz")).rejects.toThrow();
    // The React hook's options are the Aptos client's, so this can arrive from typed code.
    await expect(sui.getActivity(ALICE, { withValue: true } as object)).rejects.toThrow(/withValue is not served/);
    expect(() => sui.activity(ALICE, () => {}, { withValue: true } as object)).toThrow(/withValue is not served/);
  });
});
