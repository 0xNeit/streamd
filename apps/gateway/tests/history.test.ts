import { Database } from "bun:sqlite";
import { afterEach, describe, expect, it } from "bun:test";
import { StreamdClient, StreamdNetworkError, eventId, parseEvent } from "@streamd/core";
import type { EventAdapter, EventDescriptor, FetchOptions } from "@streamd/core";
import { TopicHistory } from "../src/history.js";
import type { HistoryDatabase, HistoryOptions } from "../src/history.js";
import { GatewayAdapter } from "../src/adapter.js";
import { createGateway } from "../src/server.js";
import { Topics } from "../src/topics.js";
import type { Topic } from "../src/topics.js";
import { CountingAdapter, PINGS, ev, waitFor } from "./helpers.js";

const cleanup: (() => void)[] = [];
afterEach(() => {
  for (const done of cleanup.splice(0).reverse()) done();
});

const open = () => new Database(":memory:") as unknown as HistoryDatabase & Database;

function gateway(db: HistoryDatabase, adapter: EventAdapter, history: Partial<HistoryOptions> = {}, buffer = 2) {
  const client = new StreamdClient({ adapter, defaults: { maxErrors: 1 } });
  const errors: string[] = [];
  const topics = new Topics({
    client,
    maxTopics: 4,
    buffer,
    linger: 1000,
    pollInterval: 5,
    history: new TopicHistory({ db, source: "test", ...history }),
    onError: (err) => errors.push(err.message),
  });
  cleanup.push(() => {
    topics.close();
    client.destroy();
  });
  return { topics, client, errors };
}

const versions = (topic: Topic, after: number) => topic.read(after, 1000)?.map((e) => Number(parseEvent(e.line).version));

/** Waits until the topic is following, so a pushed event is after its start. */
async function following(topic: Topic): Promise<void> {
  await topic.subscription!.caughtUp;
}

describe("topics kept in a database", () => {
  it("serves ids past the ring, and carries on with the same ids and no gap after a restart", async () => {
    const db = open();
    const adapter = new CountingAdapter();
    const first = gateway(db, adapter);
    const topic = first.topics.open(PINGS);
    await following(topic);
    adapter.push(ev(1), ev(2), ev(3), ev(4), ev(5));
    await waitFor(() => topic.seq === 5);
    expect(topic.buffered).toBe(2);
    expect(topic.position(topic.id(1))).toBe(1);
    expect(versions(topic, 1)).toEqual([2, 3, 4, 5]);
    first.topics.close();

    adapter.push(ev(6), ev(7));
    const again = gateway(db, adapter).topics.open(PINGS);
    expect(again.epoch).toBe(topic.epoch);
    await waitFor(() => again.seq === 7);
    expect(versions(again, again.position(topic.id(3))!)).toEqual([4, 5, 6, 7]);
  });

  it("skips events saved before a crash that lost their position", async () => {
    const db = open();
    const adapter = new CountingAdapter();
    const first = gateway(db, adapter);
    const topic = first.topics.open(PINGS);
    await following(topic);
    adapter.push(ev(1));
    await waitFor(() => topic.seq === 1);
    await Bun.sleep(5);
    const before = db.query("SELECT cursor, cursor_seq FROM streamd_topics").get() as { cursor: string; cursor_seq: number };
    adapter.push(ev(2), ev(3));
    await waitFor(() => topic.seq === 3);
    first.topics.close();
    db.query("UPDATE streamd_topics SET cursor = ?, cursor_seq = ?").run(before.cursor, before.cursor_seq);
    expect(before.cursor_seq).toBe(1);

    const again = gateway(db, adapter).topics.open(PINGS);
    expect(again.seq).toBe(3);
    adapter.push(ev(4));
    await waitFor(() => again.seq === 4);
    expect(versions(again, 0)).toEqual([1, 2, 3, 4]);
  });

  it.each(["the node is down until the poller gives up", "it stops before its first page"])("keeps the ids when, after a crash, %s", async (how) => {
    const db = open();
    const adapter = new CountingAdapter();
    const first = gateway(db, adapter);
    const topic = first.topics.open(PINGS);
    await following(topic);
    adapter.push(ev(1));
    await waitFor(() => topic.seq === 1);
    await Bun.sleep(5);
    const { cursor } = db.query("SELECT cursor FROM streamd_topics").get() as { cursor: string };
    adapter.push(ev(2), ev(3));
    await waitFor(() => topic.seq === 3);
    first.topics.close();
    db.query("UPDATE streamd_topics SET cursor = ?, cursor_seq = 1").run(cursor);

    if (how.startsWith("the node")) {
      const second = gateway(db, { fetchEvents: async () => Promise.reject(new StreamdNetworkError("down")) });
      second.topics.open(PINGS);
      await waitFor(() => second.topics.size === 0);
    } else {
      const second = gateway(db, adapter);
      second.topics.open(PINGS);
      second.topics.close();
    }
    const again = gateway(db, adapter).topics.open(PINGS);
    adapter.push(ev(4));
    await waitFor(() => again.seq >= 4);
    await Bun.sleep(20);
    expect(again.epoch).toBe(topic.epoch);
    expect(versions(again, 0)).toEqual([1, 2, 3, 4]);
  });

  it("saves a quiet topic's position, and sweeps expired topics but never a running one", async () => {
    const db = open();
    const adapter = new CountingAdapter();
    const { topics } = gateway(db, adapter, { saveInterval: 5 });
    const topic = topics.open(PINGS);
    await following(topic);
    adapter.push(ev(1));
    await waitFor(() => topic.seq === 1);
    await Bun.sleep(5);
    db.exec("INSERT INTO streamd_topics VALUES ('old', 'aaaaaaaa', 'c', 0, 0)");
    db.exec("INSERT INTO streamd_topics SELECT 'empty' || value, 'aaaaaaaa', 'c', 0, 0 FROM json_each('[1,2,3,4,5]')");
    db.exec("INSERT INTO streamd_topic_events VALUES ('old', 1, 'x'), ('old', 10002, 'y')");
    db.exec("UPDATE streamd_topics SET saved_at = 0, cursor = 'stale'");
    await waitFor(() => (db.query("SELECT COUNT(*) AS n FROM streamd_topics").get() as { n: number }).n === 1);
    const row = db.query("SELECT cursor, saved_at FROM streamd_topics").get() as { cursor: string; saved_at: number };
    expect(row.cursor).not.toBe("stale");
    expect(row.saved_at).toBeGreaterThan(0);
    expect(versions(topic, 0)).toEqual([1]);
    expect(db.query("SELECT COUNT(*) AS n FROM streamd_topic_events").get()).toEqual({ n: 1 });
  });

  it("starts afresh past maxAge, or under another source", async () => {
    const db = open();
    const adapter = new CountingAdapter();
    const first = gateway(db, adapter);
    const topic = first.topics.open(PINGS);
    await following(topic);
    adapter.push(ev(1));
    await waitFor(() => topic.seq === 1);
    first.topics.close();
    const other = gateway(db, adapter, { source: "other" }).topics.open(PINGS);
    expect(other.epoch).not.toBe(topic.epoch);
    db.query("UPDATE streamd_topics SET saved_at = saved_at - 7200000").run();
    const fresh = gateway(db, adapter).topics.open(PINGS);
    expect(fresh.epoch).not.toBe(topic.epoch);
    expect(fresh.position(topic.id(0))).toBeUndefined();
    // Its own rows went at once, and the other source's are left to the sweep.
    expect(db.query("SELECT COUNT(*) AS n FROM streamd_topic_events").get()).toEqual({ n: 0 });
  });

  it("holds the newest keep events", async () => {
    const adapter = new CountingAdapter();
    const topic = gateway(open(), adapter, { keep: 3 }).topics.open(PINGS);
    await following(topic);
    adapter.push(ev(1), ev(2), ev(3), ev(4), ev(5));
    await waitFor(() => topic.seq === 5);
    await Bun.sleep(5);
    expect(topic.position(topic.id(1))).toBeUndefined();
    expect(versions(topic, topic.position(topic.id(2))!)).toEqual([3, 4, 5]);
  });

  it("ends the topic rather than send an event it could not save", async () => {
    const db = open();
    const adapter = new CountingAdapter();
    const { topics, errors } = gateway(db, adapter);
    const topic = topics.open(PINGS);
    await following(topic);
    const seen: unknown[] = [];
    const ended: string[] = [];
    topics.join(topic, { deliver: (e) => seen.push(...e), end: (m) => ended.push(m) });
    db.exec("CREATE TRIGGER full BEFORE INSERT ON streamd_topic_events BEGIN SELECT RAISE(ABORT, 'disk full'); END");
    adapter.push(ev(1));
    await waitFor(() => ended.length === 1);
    expect([seen, topic.seq, topics.size]).toEqual([[], 0, 0]);
    expect(errors.join()).toContain("disk full");
    db.exec("DROP TRIGGER full");
    const again = topics.open(PINGS);
    await waitFor(() => again.seq === 1);
    expect(again.epoch).toBe(topic.epoch);
  });

  it("forgets a position the node has pruned, so the next client starts afresh", async () => {
    const db = open();
    const adapter = new CountingAdapter();
    const first = gateway(db, adapter);
    const topic = first.topics.open(PINGS);
    await following(topic);
    first.topics.close();
    const pruned = {
      fetchEvents: async (descriptor: EventDescriptor, options: FetchOptions) => {
        if (options.cursor !== undefined) throw new StreamdNetworkError("pruned", 410);
        return adapter.fetchEvents(descriptor, options);
      },
    };
    const second = gateway(db, pruned);
    const stale = second.topics.open(PINGS);
    expect(stale.epoch).toBe(topic.epoch);
    await waitFor(() => second.topics.size === 0);
    expect(second.topics.open(PINGS).epoch).not.toBe(topic.epoch);
  });

  it("carries a GatewayAdapter's topic cursor and a stream's last id across a restart", async () => {
    const db = open();
    const source = new CountingAdapter();
    const start = () => {
      const client = new StreamdClient({ adapter: source });
      const running = createGateway({ client, adapter: source, pollInterval: 5, history: { db, source: "test" } });
      cleanup.push(() => {
        running.close();
        client.destroy();
      });
      const adapter = new GatewayAdapter({ url: "http://localhost/", fetch: async (url, init) => (await running.fetch(new Request(url, init)))! });
      return { running, adapter };
    };
    const first = start();
    const page = await first.adapter.fetchEvents(PINGS, {});
    await waitFor(() => (db.query("SELECT COUNT(*) AS n FROM streamd_topics WHERE cursor IS NOT NULL").get() as { n: number }).n === 1);
    first.running.close();
    source.push(ev(1), ev(2));
    const second = start();
    let next = page.nextCursor;
    const got: string[] = [];
    for (let i = 0; i < 200 && got.length < 2; i++) {
      const more = await second.adapter.fetchEvents(PINGS, { cursor: next });
      got.push(...more.events.map(eventId));
      next = more.nextCursor;
      await Bun.sleep(5);
    }
    expect(got).toEqual(["1:0", "2:0"]);
  });

  it("tells a GatewayAdapter its topic is failing until it reads again", async () => {
    const source = new CountingAdapter();
    const healthy = source.fetchEvents.bind(source);
    const client = new StreamdClient({ adapter: source, defaults: { maxErrors: 1 } });
    const running = createGateway({ client, adapter: source, pollInterval: 5, history: { db: open(), source: "test" } });
    cleanup.push(() => {
      running.close();
      client.destroy();
    });
    const adapter = new GatewayAdapter({ url: "http://localhost/", fetch: async (url, init) => (await running.fetch(new Request(url, init)))! });
    const { nextCursor: cursor } = await adapter.fetchEvents(PINGS, {});
    await Bun.sleep(20);
    const read = () => adapter.fetchEvents(PINGS, { cursor }).then((page) => page.events.length, (err: StreamdNetworkError) => err.statusCode);
    source.fetchEvents = async () => Promise.reject(new StreamdNetworkError("down"));
    await waitFor(() => running.status().topics.length === 0);
    expect([await read(), await read()]).toEqual([503, 503]);
    source.fetchEvents = healthy;
    source.push(ev(1));
    let scanning = 0;
    // A sparse type first scans pages that hold nothing: working, so no longer a failure.
    source.fetchEvents = async () => ({ events: [], nextCursor: `${++scanning}`, hasMore: true });
    await read();
    await waitFor(() => scanning > 3);
    expect(await read()).toBe(0);
    source.fetchEvents = async (d, o) => healthy(d, { ...o, cursor: undefined });
    let got: number | undefined;
    for (let i = 0; i < 200 && got !== 1; i++) {
      got = await read();
      await Bun.sleep(5);
    }
    expect(got).toBe(1);
  });

  it("closes a stream whose backlog cannot be read", async () => {
    const db = open();
    const source = new CountingAdapter();
    const client = new StreamdClient({ adapter: source });
    const running = createGateway({ client, adapter: source, pollInterval: 5, buffer: 1, maxQueuedBytes: 300, history: { db, source: "test" } });
    cleanup.push(() => {
      running.close();
      client.destroy();
    });
    const url = `http://localhost/v1/events?descriptor=${encodeURIComponent(JSON.stringify(PINGS))}`;
    const first = (await running.fetch(new Request(url)))!;
    const reader = first.body!.getReader();
    const id = /^id: (\S+)/.exec(new TextDecoder().decode((await reader.read()).value))![1]!;
    await Bun.sleep(20);
    source.push(...Array.from({ length: 300 }, (_, i) => ev(i + 1)));
    await waitFor(() => running.status().topics[0]?.lastEventId.endsWith(":300") === true);
    await reader.cancel().catch(() => {});
    const behind = (await running.fetch(new Request(`${url}&lastEventId=${id}`)))!;
    db.exec("DROP TABLE streamd_topic_events");
    await expect(behind.text()).rejects.toThrow();
    expect(running.status().connections).toBe(0);
  });
});
