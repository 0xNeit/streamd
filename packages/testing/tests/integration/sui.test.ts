import { describe, expect, it } from "bun:test";
import { Transaction } from "@mysten/sui/transactions";
import { StreamdAssertionError, whereField } from "@streamd/core";
import { startSuiLocalnet } from "../../src/sui.js";

/** Starts a real network with the installed `sui` CLI. Run with `bun run test:localnet`. */
const enabled = process.env.STREAMD_LOCALNET === "1";
const COUNTER = new URL("../fixtures/sui-counter", import.meta.url).pathname;

describe.skipIf(!enabled)("startSuiLocalnet (sui CLI)", () => {
  it("publishes a package, calls it and asserts its event", async () => {
    const localnet = await startSuiLocalnet();
    try {
      const account = await localnet.fundedAccount();
      expect((await localnet.client.getEvents({ kind: "module", eventType: "0x2::a::B" }, { fromVersion: 0n }).then(() => "served", String))).toMatch(/served|UNIMPLEMENTED/);
      const { packageId, transactionHash } = await localnet.publish(COUNTER, { account });
      expect(transactionHash).toMatch(/^[1-9A-HJ-NP-Za-km-z]{43,44}$/);

      const transaction = new Transaction();
      transaction.moveCall({ target: `${packageId}::counter::bump`, arguments: [transaction.pure.u64(42)] });
      const sent = await account.signAndExecuteTransaction({ transaction, client: localnet.sui });
      const tx = localnet.client.expectEvents(sent.Transaction!.digest, { decode: ["value"] });
      const bumped = { kind: "module", eventType: `${packageId}::counter::Bumped` } as const;
      const [event] = await tx.toEmit(bumped, whereField("value", 42n));
      expect(event.sender).toBe(account.toSuiAddress());
      expect(event.entryFunction?.function).toBe(`${packageId}::counter::bump`);
      await expect(tx.notToEmit(bumped)).rejects.toThrow(StreamdAssertionError);
    } finally {
      await localnet.stop();
    }
    expect(await fetch(localnet.faucetUrl).then(() => true, () => false)).toBe(false);
  }, 180_000);
});
