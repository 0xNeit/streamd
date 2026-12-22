import { afterEach, describe, expect, it } from "bun:test";
import { StreamdClient, StreamdNetworkError, adapterMetrics, parseEvent } from "@streamd/core";
import type { EventAdapter, EventDescriptor } from "@streamd/core";
import { createGateway } from "../src/server.js";
import type { Gateway, GatewayOptions } from "../src/server.js";
import { CountingAdapter, PING, PINGS, ev, waitFor } from "./helpers.js";

const open: { gateway: Gateway; client: StreamdClient }[] = [];

function setup(options: Partial<GatewayOptions> = {}, adapter: EventAdapter = new CountingAdapter()) {
  const client = new StreamdClient({ adapter });
  const gateway = createGateway({ client, pollInterval: 10, ...options });
  open.push({ gateway, client });
  return gateway;
}

afterEach(() => {
  for (const { gateway, client } of open.splice(0)) {
    gateway.close();
    client.destroy();
  }
});

async function call(gateway: Gateway, request: Request): Promise<Response> {
  return (await gateway.fetch(request))!;
}

function eventsUrl(descriptor: EventDescriptor = PINGS, extra = ""): string {
  return `http://localhost/v1/events?descriptor=${encodeURIComponent(JSON.stringify(descriptor))}${extra}`;
}

/** Reads an SSE body as it arrives. */
function reader(response: Response) {
  const stream = response.body!.pipeThrough(new TextDecoderStream()).getReader();
  let text = "";
  let done = false;
  void (async () => {
    for (;;) {
      const chunk = await stream.read();
      if (chunk.done) break;
      text += chunk.value;
    }
    done = true;
  })().catch(() => (done = true));
  return {
    get text() {
      return text;
    },
    get done() {
      return done;
    },
    /** The `id`s and event versions received so far. */
    frames() {
      return [...text.matchAll(/^id: (\S+)\ndata: (.*)$/gm)].map((m) => ({ id: m[1]!, version: parseEvent(m[2]!).version }));
    },
    cancel: () => stream.cancel(),
  };
}

describe("SSE streams", () => {
  it("streams one topic's events to several clients from one walk", async () => {
    const adapter = new CountingAdapter();
    const gateway = setup({}, adapter);
    const a = await call(gateway, new Request(eventsUrl()));
    const b = await call(gateway, new Request(eventsUrl({ kind: "module", eventType: [PING] })));
    expect(a.headers.get("content-type")).toBe("text/event-stream");
    const ra = reader(a);
    const rb = reader(b);
    adapter.push(ev(1), ev(2));
    await waitFor(() => rb.frames().length === 2);
    expect(ra.frames().map((f) => f.version)).toEqual([1n, 2n]);
    expect(ra.frames().map((f) => f.id)).toEqual(rb.frames().map((f) => f.id));
    expect(gateway.status()).toMatchObject({ connections: 2, topics: [{ clients: 2, buffered: 2 }] });
    await ra.cancel();
    await waitFor(() => gateway.status().connections === 1);
  });

  it("resumes after Last-Event-ID, by header or query, with no gap and no repeat", async () => {
    const adapter = new CountingAdapter();
    const gateway = setup({}, adapter);
    const first = reader(await call(gateway, new Request(eventsUrl())));
    adapter.push(ev(1), ev(2));
    await waitFor(() => first.frames().length === 2);
    const last = first.frames()[0]!.id;
    await first.cancel();
    adapter.push(ev(3));
    const byHeader = reader(await call(gateway, new Request(eventsUrl(), { headers: { "last-event-id": last } })));
    const byQuery = reader(await call(gateway, new Request(eventsUrl(PINGS, `&lastEventId=${last}`))));
    await waitFor(() => byHeader.frames().length === 2 && byQuery.frames().length === 2);
    expect(byHeader.frames().map((f) => f.version)).toEqual([2n, 3n]);
    expect(byQuery.frames().map((f) => f.version)).toEqual([2n, 3n]);
  });

  it("answers 410 for a resume point no longer held", async () => {
    const adapter = new CountingAdapter();
    const gateway = setup({ buffer: 1 }, adapter);
    const first = reader(await call(gateway, new Request(eventsUrl())));
    adapter.push(ev(1), ev(2));
    await waitFor(() => first.frames().length === 2);
    const response = await call(gateway, new Request(eventsUrl(), { headers: { "last-event-id": first.frames()[0]!.id.replace(/:\d+$/, ":0") } }));
    expect(response.status).toBe(410);
    expect(((await response.json()) as { error: { statusCode: number } }).error.statusCode).toBe(410);
    expect((await call(gateway, new Request(eventsUrl(), { headers: { "last-event-id": "ffffffff:1" } }))).status).toBe(410);
  });

  it("ends every stream on a topic whose poller gave up", async () => {
    const client = new StreamdClient({
      adapter: { fetchEvents: async () => Promise.reject(new StreamdNetworkError("down")) },
      defaults: { maxErrors: 1 },
    });
    const ending = createGateway({ client, pollInterval: 1 });
    open.push({ gateway: ending, client });
    const stream = reader(await call(ending, new Request(eventsUrl())));
    await waitFor(() => stream.done);
    expect(stream.text).toContain("event: end\ndata: {\"message\":\"Polling failed (1/1): down\"}");
    expect(ending.status().connections).toBe(0);
  });

  it("closes a stream whose client falls behind maxQueuedBytes", async () => {
    const adapter = new CountingAdapter();
    const gateway = setup({ maxQueuedBytes: 200 }, adapter);
    const response = await call(gateway, new Request(eventsUrl()));
    adapter.push(ev(1), ev(2), ev(3));
    await waitFor(() => gateway.status().connections === 0);
    // Nothing read the body, so the queue passed the bound and the stream errored, dropping what was queued.
    await expect(response.text()).rejects.toThrow();
  });

  it("feeds a resuming client a backlog many times maxQueuedBytes, then follows live", async () => {
    const adapter = new CountingAdapter();
    const gateway = setup({ maxQueuedBytes: 2000, keepAlive: 1 }, adapter);
    const holding = reader(await call(gateway, new Request(eventsUrl())));
    await waitFor(() => holding.text.startsWith("id: "));
    const start = /^id: (\S+)/.exec(holding.text)![1]!;
    adapter.push(...Array.from({ length: 900 }, (_, i) => ev(i + 1)));
    await waitFor(() => gateway.status().topics[0]?.buffered === 900);
    const response = await call(gateway, new Request(eventsUrl(PINGS, `&lastEventId=${start}`)));
    // Nothing reads yet: the stream waits rather than being dropped, even as events arrive.
    adapter.push(ev(901));
    await waitFor(() => gateway.status().topics[0]?.buffered === 901);
    await Bun.sleep(20);
    const stream = reader(response);
    await waitFor(() => stream.frames().length === 901);
    adapter.push(ev(902));
    await waitFor(() => stream.frames().length === 902);
    expect(stream.frames().map((f) => Number(f.version))).toEqual(Array.from({ length: 902 }, (_, i) => i + 1));
  });

  it("sends keepalive comments", async () => {
    const gateway = setup({ keepAlive: 10 });
    const stream = reader(await call(gateway, new Request(eventsUrl())));
    await waitFor(() => stream.text.includes(": keepalive\n\n"));
  });
});

describe("requests", () => {
  it("refuses a bad or missing descriptor with 400", async () => {
    const gateway = setup();
    expect((await call(gateway, new Request("http://localhost/v1/events"))).status).toBe(400);
    expect((await call(gateway, new Request("http://localhost/v1/events?descriptor=nope"))).status).toBe(400);
    const bad = await call(gateway, new Request(eventsUrl({ kind: "module", eventType: "x" } as never)));
    expect(bad.status).toBe(400);
    expect(((await bad.json()) as { error: { name: string } }).error.name).toBe("StreamdError");
  });

  it("refuses limits that are not positive integers", () => {
    const client = new StreamdClient({ adapter: new CountingAdapter() });
    for (const bad of [{ maxTopics: 0 }, { maxUpstreamRequests: -1 }, { buffer: 1.5 }]) {
      expect(() => createGateway({ client, ...bad })).toThrow(/must be a positive integer/);
    }
    client.destroy();
  });

  it("answers 404 for an unknown route", async () => {
    expect((await call(setup(), new Request("http://localhost/nope"))).status).toBe(404);
  });

  it("with no token, refuses a Host that is not loopback, as a rebound name would be", async () => {
    const gateway = setup();
    expect((await call(gateway, new Request("http://evil.example:8787/v1/status"))).status).toBe(401);
    expect((await call(gateway, new Request("http://127.0.0.1:8787/v1/status"))).status).toBe(200);
    expect((await call(gateway, new Request("http://[::1]:8787/v1/status"))).status).toBe(200);
    expect((await call(setup({ token: "t" }), new Request("http://evil.example/v1/status?access_token=t"))).status).toBe(200);
  });

  it("opens with the id it starts after, so a client that saw no event still resumes", async () => {
    const adapter = new CountingAdapter();
    const gateway = setup({}, adapter);
    const quiet = reader(await call(gateway, new Request(eventsUrl())));
    await waitFor(() => /^id: \S+\n\n/.test(quiet.text));
    const id = /^id: (\S+)/.exec(quiet.text)![1]!;
    await quiet.cancel();
    adapter.push(ev(1));
    const back = reader(await call(gateway, new Request(eventsUrl(), { headers: { "last-event-id": id } })));
    await waitFor(() => back.frames().length === 1);
    expect(back.frames()[0]!.version).toBe(1n);
  });

  it("needs the token as a bearer header or access_token when one is set", async () => {
    const gateway = setup({ token: "s3cret" });
    expect((await call(gateway, new Request("http://localhost/v1/status"))).status).toBe(401);
    expect((await call(gateway, new Request("http://localhost/v1/status", { headers: { authorization: "Bearer wrong" } }))).status).toBe(401);
    expect((await call(gateway, new Request("http://localhost/v1/status", { headers: { authorization: "Bearer s3cret" } }))).status).toBe(200);
    expect((await call(gateway, new Request("http://localhost/v1/status?access_token=s3cret"))).status).toBe(200);
  });

  it("answers allowed origins with CORS headers and preflights", async () => {
    const gateway = setup({ allowOrigins: ["https://app.example"] });
    const ok = await call(gateway, new Request("http://localhost/v1/status", { headers: { origin: "https://app.example" } }));
    expect(ok.headers.get("access-control-allow-origin")).toBe("https://app.example");
    const other = await call(gateway, new Request("http://localhost/v1/status", { headers: { origin: "https://evil.example" } }));
    expect(other.headers.get("access-control-allow-origin")).toBeNull();
    const preflight = await call(gateway, new Request("http://localhost/v1/fetch", { method: "OPTIONS", headers: { origin: "https://app.example" } }));
    expect(preflight.status).toBe(204);
    expect(preflight.headers.get("access-control-allow-headers")).toContain("authorization");
    const any = setup({ allowOrigins: ["*"] });
    const star = await call(any, new Request("http://localhost/v1/status", { headers: { origin: "https://x.example" } }));
    expect(star.headers.get("access-control-allow-origin")).toBe("*");
  });

  it("refuses streams past maxConnections and topics past maxTopics with 503", async () => {
    const gateway = setup({ maxConnections: 1, maxTopics: 1 });
    reader(await call(gateway, new Request(eventsUrl())));
    expect((await call(gateway, new Request(eventsUrl()))).status).toBe(503);
    const topics = setup({ maxTopics: 1 });
    reader(await call(topics, new Request(eventsUrl())));
    const second = await call(topics, new Request(eventsUrl({ kind: "module", eventType: "0x1::other::Event" })));
    expect(second.status).toBe(503);
  });

  it("closes every stream on close()", async () => {
    const gateway = setup();
    const stream = reader(await call(gateway, new Request(eventsUrl())));
    gateway.close();
    await waitFor(() => stream.done);
    expect(gateway.status()).toEqual({ topics: [], connections: 0, webhooks: 0 });
  });
});

describe("metrics", () => {
  const SAMPLE = /^[a-zA-Z_:][a-zA-Z0-9_:]*(\{[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\]|\\.)*"(?:,[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\]|\\.)*")*\})? -?[0-9.e+-]+$/;

  /** The sample lines, each checked against the exposition format, as `name{labels}` to value. */
  async function scrape(gateway: Gateway, init?: RequestInit): Promise<Map<string, number>> {
    const response = await call(gateway, new Request("http://localhost/metrics", init));
    expect(response.status).toBe(200);
    expect(response.headers.get("content-type")).toBe("text/plain; version=0.0.4; charset=utf-8");
    const samples = new Map<string, number>();
    for (const line of (await response.text()).trimEnd().split("\n")) {
      if (line.startsWith("# HELP ") || line.startsWith("# TYPE ")) continue;
      expect(line).toMatch(SAMPLE);
      const at = line.lastIndexOf(" ");
      samples.set(line.slice(0, at), Number(line.slice(at + 1)));
    }
    return samples;
  }

  it("serves under /v1/status's auth rule", async () => {
    const guarded = setup({ token: "s3cret" });
    expect((await call(guarded, new Request("http://localhost/metrics"))).status).toBe(401);
    expect((await call(guarded, new Request("http://localhost/metrics", { headers: { authorization: "Bearer wrong" } }))).status).toBe(401);
    await scrape(guarded, { headers: { authorization: "Bearer s3cret" } });
    expect((await call(guarded, new Request("http://localhost/metrics?access_token=s3cret"))).status).toBe(200);
    const open = setup();
    expect((await call(open, new Request("http://evil.example:8787/metrics"))).status).toBe(401);
    expect((await call(open, new Request("http://127.0.0.1:8787/metrics"))).status).toBe(200);
    expect((await call(open, new Request("http://localhost/metrics", { method: "POST" }))).status).toBe(404);
  });

  it("reports topics, streams by transport, webhooks by status and events held", async () => {
    const adapter = new CountingAdapter();
    const gateway = setup({}, adapter);
    const before = await scrape(gateway);
    expect(before.get("streamd_gateway_topics")).toBe(0);
    expect(before.get('streamd_gateway_streams{transport="sse"}')).toBe(0);
    expect(before.get('streamd_gateway_streams{transport="websocket"}')).toBe(0);
    expect(before.get('streamd_gateway_webhooks{status="active"}')).toBe(0);
    expect(before.get('streamd_gateway_webhooks{status="failed"}')).toBe(0);
    const stream = reader(await call(gateway, new Request(eventsUrl())));
    await waitFor(() => stream.text.startsWith("id:"));
    adapter.push(ev(1), ev(2));
    await waitFor(() => stream.frames().length === 2);
    const after = await scrape(gateway);
    expect(after.get("streamd_gateway_topics")).toBe(1);
    expect(after.get('streamd_gateway_streams{transport="sse"}')).toBe(1);
    expect(after.get("streamd_gateway_buffered_events")).toBe(2);
    expect([...after.keys()].some((key) => key.startsWith("streamd_gateway_adapter_"))).toBe(false);
  });

  it("renders the adapter snapshots it is given, labelled, through toPrometheus", async () => {
    const counted = adapterMetrics(new CountingAdapter());
    const client = new StreamdClient({ adapter: counted.adapter });
    const gateway = createGateway({ client, pollInterval: 10, metrics: () => [{ snapshot: counted.snapshot(), labels: { source: "node", node: "0" } }] });
    open.push({ gateway, client });
    reader(await call(gateway, new Request(eventsUrl())));
    await waitFor(() => (counted.snapshot().fetchEvents?.requests ?? 0) > 0);
    const samples = await scrape(gateway);
    expect(samples.get('streamd_gateway_adapter_requests_total{source="node",node="0",method="fetchEvents"}')).toBeGreaterThan(0);
    expect(gateway.metrics()).toContain("# TYPE streamd_gateway_adapter_requests_total counter");
  });
});

describe("scoped tokens", () => {
  const tokens = [
    { name: "page", token: "s-token", scopes: ["streams"] as const },
    { name: "reader", token: "f-token", scopes: ["fetch"] as const },
    { name: "ops", token: "w-token", scopes: ["webhooks", "fetch"] as const },
  ];
  const routes: [string, string, string | undefined][] = [
    ["GET", eventsUrl(), "streams"],
    ["GET", eventsUrl().replace("/v1/events", "/v1/ws"), "streams"],
    ["POST", "http://localhost/v1/fetch", "fetch"],
    ["POST", "http://localhost/v1/head", "fetch"],
    ["POST", "http://localhost/v1/earliest", "fetch"],
    ["GET", "http://localhost/v1/webhooks", "webhooks"],
    ["POST", "http://localhost/v1/webhooks/0123456789abcdef/rotate", "webhooks"],
    ["GET", "http://localhost/v1/status", undefined],
    ["GET", "http://localhost/metrics", undefined],
    ["GET", "http://localhost/v1/webhooksx", undefined],
  ];

  it("opens each route to the full token and the tokens with its scope only", async () => {
    const gateway = setup({ token: "full", tokens });
    const status = async (method: string, url: string, token?: string) =>
      (await call(gateway, new Request(url, { method, headers: token === undefined ? {} : { authorization: `Bearer ${token}` } }))).status;
    for (const [method, url, scope] of routes) {
      for (const refused of [undefined, "", "other", "s-toke", "s-token2"]) expect(await status(method, url, refused)).toBe(401);
      expect([401, 403]).not.toContain(await status(method, url, "full"));
      for (const { token, scopes } of tokens) {
        const allowed = scope !== undefined && (scopes as readonly string[]).includes(scope);
        const got = await status(method, url, token);
        if (allowed) expect([401, 403]).not.toContain(got);
        else expect(got).toBe(403);
      }
    }
    expect((await call(gateway, new Request(`${eventsUrl()}&access_token=s-token`))).status).toBe(200);
  });

  it("asks for a token once any is set, even on loopback, and refuses bad ones without showing them", async () => {
    const gateway = setup({ tokens });
    expect((await call(gateway, new Request(eventsUrl()))).status).toBe(401);
    expect((await call(gateway, new Request("http://localhost/v1/status", { headers: { authorization: "Bearer s-token" } }))).status).toBe(403);
    const bad: [GatewayOptions["tokens"], string][] = [
      [[{ name: "a", token: "", scopes: ["streams"] }], 'token "a" must not be empty'],
      [[{ name: "a", token: "hidden", scopes: [] }], 'token "a" needs scopes'],
      [[{ name: "a", token: "hidden", scopes: ["all" as "fetch"] }], 'token "a" needs scopes'],
      [[tokens[0]!, { name: "b", token: "s-token", scopes: ["fetch"] }], 'token "b" is given twice'],
    ];
    for (const [value, message] of bad) {
      let error: unknown;
      try {
        setup({ tokens: value });
      } catch (err) {
        error = err;
      }
      expect(String(error)).toContain(message);
      expect(String(error)).not.toMatch(/hidden|s-token/);
    }
    expect(() => setup({ tokens: [] })).toThrow("tokens must not be empty");
    expect(() => setup({ token: "" })).toThrow("token must not be empty");
    // Webhooks start delivering as they load, so a refusal must come before their file is read.
    expect(() => setup({ tokens: [], webhooks: { file: "/nonexistent/dir/w.json" } })).toThrow("tokens must not be empty");
  });
});
