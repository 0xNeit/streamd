import { beforeEach, describe, expect, it } from "bun:test";
import { MemoryAdapter, StreamdClient, StreamdError, checkAdapter, type StreamdEvent } from "@streamd/core";
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { IndexedDbEventStore, IndexedDbStoreAdapter, storeEvents } from "../src/index.js";

const A = "0x1::m::A";
const G = "0x1::m::G";
const ev = (version: bigint, eventIndex = 0, type = A, data: unknown = { n: `${version}` }): StreamdEvent => ({
  type,
  data,
  version,
  sequenceNumber: 0n,
  eventIndex,
  transactionHash: `0x${version.toString(16)}`,
  timestamp: version * 1000n,
});
const module = (...eventType: string[]) => ({ kind: "module" as const, eventType: eventType as `${string}::${string}::${string}`[] });
const ids = (events: readonly StreamdEvent[]) => events.map((e) => `${e.version}:${e.eventIndex}`);

let indexedDB: InstanceType<typeof IDBFactory>;
const open = (namespace = "n") => new IndexedDbEventStore({ namespace, indexedDB, IDBKeyRange });
beforeEach(() => {
  indexedDB = new IDBFactory();
});

describe("IndexedDbEventStore", () => {
  it("keeps events and cursors across instances, upserting by version and index", async () => {
    await open().write([ev(5n), ev(5n, 1)], { name: "s", cursor: "c1" });
    await open().write([ev(5n, 1, A, { n: "new" })], { name: "s", cursor: undefined });
    const adapter = new IndexedDbStoreAdapter(open());
    expect((await adapter.fetchEvents(module(A))).events).toEqual([ev(5n), ev(5n, 1, A, { n: "new" })]);
    expect(await open().readCursor("s")).toBe("c1");
    expect(await open().readCursor("other")).toBeUndefined();
    expect((await new IndexedDbStoreAdapter(open("other")).fetchEvents(module(A))).events).toEqual([]);
  });

  it("writes nothing when one event or the checkpoint is bad", async () => {
    const store = open();
    await expect(store.write([ev(1n), ev(-1n)])).rejects.toThrow(/Not a valid version/);
    await expect(store.write([ev(1n), ev(2n, 1.5)])).rejects.toThrow(/Not a valid eventIndex/);
    await expect(store.write([ev(1n)], { name: "", cursor: "c" })).rejects.toThrow(/non-empty name/);
    await expect(store.write([ev(1n)], { name: "s", cursor: 5 as never })).rejects.toThrow(/must be a string/);
    expect(await new IndexedDbStoreAdapter(store).getHeadVersion()).toBe(0n);
  });

  it("prunes below a version, fails reads under it with a 410, and never lowers the edge", async () => {
    const store = open();
    const adapter = new IndexedDbStoreAdapter(store);
    await store.write([ev(1n), ev(9n), ev(10n), ev(100n)], { name: "s", cursor: "c" });
    await store.prune({ beforeVersion: 10n });
    await store.prune({ beforeVersion: 3n });
    expect(ids((await adapter.fetchEvents(module(A))).events)).toEqual(["10:0", "100:0"]);
    for (const options of [{ fromVersion: 9n }, { cursor: "9:0" }, { toVersion: 9n }]) {
      await expect(adapter.fetchEvents(module(A), options)).rejects.toMatchObject({ statusCode: 410 });
    }
    await expect(adapter.getTransactionEventsByVersion(9n)).rejects.toMatchObject({ statusCode: 410 });
    expect([await adapter.getEarliestVersion(), await adapter.getHeadVersion()]).toEqual([10n, 100n]);
    await store.prune({ beforeVersion: 500n });
    expect([await adapter.getEarliestVersion(), await adapter.getHeadVersion()]).toEqual([500n, 500n]);
    expect(await store.readCursor("s")).toBe("c");
    await store.clear();
    expect([await adapter.getHeadVersion(), await store.readCursor("s")]).toEqual([0n, undefined]);
  });

  it("names the quota when the browser refuses a write, and rejects where there is no IndexedDB", async () => {
    const aborted = { error: { name: "QuotaExceededError" }, objectStore: () => ({ put: () => ({}) }), onabort: null as null | (() => void) };
    const db = { transaction: () => (queueMicrotask(() => aborted.onabort?.()), aborted) };
    const full = { open: () => { const req = { result: db, onsuccess: null as null | (() => void) }; queueMicrotask(() => req.onsuccess?.()); return req; } };
    const store = new IndexedDbEventStore({ namespace: "n", indexedDB: full as never, IDBKeyRange });
    await expect(store.write([ev(1n)])).rejects.toThrow(/quota/);
    const none = new IndexedDbEventStore({ namespace: "n" });
    await expect(none.write([ev(1n)])).rejects.toThrow("IndexedDB is not available here");
    expect(() => new IndexedDbEventStore({ namespace: "" })).toThrow(StreamdError);
  });
});

describe("IndexedDbStoreAdapter", () => {
  it("pages in version order past ten and past 2^53, one row at a time", async () => {
    const store = open();
    const big = 2n ** 63n;
    await store.write([ev(big + 1n), ev(10n), ev(9n), ev(9n, 10), ev(9n, 2), ev(big)]);
    const adapter = new IndexedDbStoreAdapter(store);
    const seen: string[] = [];
    let cursor: string | undefined;
    for (let more = true; more; ) {
      const page = await adapter.fetchEvents(module(A), { limit: 1, cursor });
      seen.push(...ids(page.events));
      cursor = page.nextCursor;
      more = page.hasMore;
    }
    expect(seen).toEqual(["9:0", "9:2", "9:10", "10:0", `${big}:0`, `${big + 1n}:0`]);
    expect(await adapter.fetchEvents(module(A), { cursor })).toEqual({ events: [], nextCursor: cursor!, hasMore: false });
    expect(ids((await adapter.fetchEvents(module(A), { fromVersion: 9n, toVersion: 10n, offset: 1, limit: 2 })).events)).toEqual(["9:2", "9:10"]);
    expect(ids((await adapter.fetchEvents(module(A), { limit: 2, orderBy: "desc" })).events)).toEqual(["9:2", "9:0"]);
    expect((await adapter.fetchEvents(module(A), { limit: 0 })).hasMore).toBe(false);
  });

  it("matches a generic type in every instantiation, an exact one alone, and overlapping types once", async () => {
    const store = open();
    await store.write([ev(3n, 0, `${G}<u8>`), ev(2n, 0, `${G}<u64>`), ev(1n, 0, `${G}x`), ev(4n)]);
    const adapter = new IndexedDbStoreAdapter(store);
    const read = async (...types: string[]) => ids((await adapter.fetchEvents(module(...types))).events);
    expect(await read(G)).toEqual(["2:0", "3:0"]);
    expect(await read(`${G}<u8>`)).toEqual(["3:0"]);
    expect(await read(A, `${G}<u64>`, G)).toEqual(["2:0", "3:0", "4:0"]);
  });

  it("returns a version's stored events whatever their type", async () => {
    const store = open();
    await store.write([ev(7n, 1, G), ev(7n), ev(8n)]);
    const adapter = new IndexedDbStoreAdapter(store);
    expect(ids((await adapter.getTransactionEventsByVersion(7n))!.events)).toEqual(["7:0", "7:1"]);
    expect(await adapter.getTransactionEventsByVersion(6n)).toBeUndefined();
  });

  it("refuses other kinds, bad types and foreign cursors", async () => {
    const adapter = new IndexedDbStoreAdapter(open());
    await expect(adapter.fetchEvents({ kind: "account", accountAddress: "0x1" })).rejects.toThrow(/module descriptors only, not account/);
    await expect(adapter.fetchEvents(module())).rejects.toThrow(/at least one/);
    await expect(adapter.fetchEvents(module("nope"))).rejects.toThrow(/Not a valid Move event type/);
    await expect(adapter.fetchEvents(module(A), { cursor: "7" })).rejects.toThrow(/Not a cursor/);
    await expect(adapter.fetchEvents(module(A), { limit: -1 })).rejects.toThrow(/Not a valid limit/);
  });

  it("passes the adapter conformance walk", async () => {
    const store = open();
    await store.write(Array.from({ length: 30 }, (_, i) => ev(BigInt(i + 1))));
    const report = await checkAdapter(new IndexedDbStoreAdapter(store), module(A), { limit: 5 });
    expect(report.results.filter((r) => r.status === "fail")).toEqual([]);
  });
});

describe("storeEvents", () => {
  const settled = async (check: () => Promise<boolean>) => {
    for (let i = 0; i < 200 && !(await check()); i++) await Bun.sleep(5);
  };

  it("resumes after a reload where it stopped, repeating and losing nothing", async () => {
    const source = new MemoryAdapter([ev(1n), ev(2n)]);
    const follow = async () => {
      const client = new StreamdClient({ adapter: source, defaultPollInterval: 5 });
      return storeEvents(client, open(), module(A), { name: "s", fromVersion: 0n });
    };
    const adapter = new IndexedDbStoreAdapter(open());
    const first = await follow();
    await first.caughtUp;
    await first[Symbol.asyncDispose]();
    const saved = await open().readCursor("s");
    expect(saved).toBeDefined();
    source.push(ev(3n));
    const second = await follow();
    await settled(async () => (await adapter.getHeadVersion()) === 3n);
    await second[Symbol.asyncDispose]();
    expect(ids((await adapter.fetchEvents(module(A))).events)).toEqual(["1:0", "2:0", "3:0"]);
    expect(await open().readCursor("s")).not.toBe(saved);
  });

  it.each(["stopped just before", "left running through"])("starts over after a clear, from a subscription %s it", async (how) => {
    const source = new MemoryAdapter([ev(1n), ev(2n)]);
    const errors: string[] = [];
    const store = open();
    const follow = () =>
      storeEvents(new StreamdClient({ adapter: source, defaultPollInterval: 5 }), store, module(A), {
        name: "s",
        fromVersion: 0n,
        onError: (error) => errors.push(`${error.message} ${String(error.cause)}`),
      });
    const adapter = new IndexedDbStoreAdapter(store);
    const first = await follow();
    await first.caughtUp;
    if (how.startsWith("stopped")) {
      const before = first.cursor;
      source.push(ev(3n));
      // Stopped as its cursor moves, so unsubscribing still has that cursor to save.
      while (first.cursor === before) await new Promise(setImmediate);
      first.unsubscribe();
    }
    await store.clear();
    if (first.active) source.push(ev(3n));
    if (first.active) {
      await settled(async () => !first.active);
      expect(errors.join()).toContain("store was cleared");
    }
    await Bun.sleep(20);
    expect(first.active).toBe(false);
    expect(await open().readCursor("s")).toBeUndefined();
    expect(await adapter.getHeadVersion()).toBe(0n);

    const second = await follow();
    await settled(async () => (await adapter.getHeadVersion()) === 3n);
    await second[Symbol.asyncDispose]();
    expect(ids((await adapter.fetchEvents(module(A))).events)).toEqual(["1:0", "2:0", "3:0"]);
  });

  it("refuses what it could not serve back, and a missing name", async () => {
    const client = new StreamdClient({ adapter: new MemoryAdapter([]) });
    const resource = { kind: "resource", accountAddress: "0x1", resourceType: "0x1::a::B" } as const;
    await expect(storeEvents(client, open(), resource, { name: "s" })).rejects.toThrow(/cannot store resource changes/);
    await expect(storeEvents(client, open(), module(A), {} as never)).rejects.toThrow(/non-empty name/);
  });
});
