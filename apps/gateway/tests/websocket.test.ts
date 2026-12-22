import { afterEach, describe, expect, it } from "bun:test";
import { StreamdClient, StreamdNetworkError, parseEvent } from "@streamd/core";
import type { EventAdapter } from "@streamd/core";
import type { Server } from "bun";
import { createGateway } from "../src/server.js";
import type { GatewayOptions, SocketData } from "../src/server.js";
import { CountingAdapter, PINGS, ev, waitFor } from "./helpers.js";

const cleanup: (() => void)[] = [];

afterEach(() => {
  for (const done of cleanup.splice(0)) done();
});

function serve(options: Partial<GatewayOptions> = {}, adapter: EventAdapter = new CountingAdapter()) {
  const client = new StreamdClient({ adapter, defaults: { maxBackoff: 1, maxErrors: 1 } });
  const gateway = createGateway({ client, pollInterval: 10, ...options });
  const server: Server<SocketData> = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch: (request, srv) => gateway.fetch(request, srv),
    websocket: gateway.websocket,
  });
  cleanup.push(() => {
    gateway.close();
    client.destroy();
    server.stop(true);
  });
  return { gateway, http: `http://127.0.0.1:${server.port}/v1/ws?descriptor=${encodeURIComponent(JSON.stringify(PINGS))}`, url: `ws://127.0.0.1:${server.port}/v1/ws?descriptor=${encodeURIComponent(JSON.stringify(PINGS))}` };
}

function connect(url: string, headers?: Record<string, string>) {
  const ws = new WebSocket(url, { headers } as never);
  const messages: { id?: string; version?: bigint; end?: string }[] = [];
  let closed: { code: number; reason: string } | undefined;
  let first: string | undefined;
  ws.onmessage = (m) => {
    const body = JSON.parse(String(m.data)) as { id?: string; event?: unknown; end?: string };
    if (body.event === undefined && body.end === undefined) {
      first = body.id;
      return;
    }
    messages.push(body.event === undefined ? { end: body.end } : { id: body.id, version: parseEvent(JSON.stringify(body.event)).version });
  };
  ws.onclose = (e) => (closed = { code: e.code, reason: e.reason });
  cleanup.push(() => ws.close());
  return {
    ws,
    messages,
    get closed() {
      return closed;
    },
    /** The id the socket's opening frame named: where it starts. */
    get first() {
      return first;
    },
    opened: new Promise<void>((resolve, reject) => {
      ws.onopen = () => resolve();
      ws.onerror = () => reject(new Error("socket error"));
    }),
  };
}

describe("WebSocket streams", () => {
  it("feeds a resuming socket a backlog many times maxQueuedBytes, then follows live", async () => {
    const adapter = new CountingAdapter();
    const { gateway, url } = serve({ maxQueuedBytes: 2000 }, adapter);
    const holding = connect(url);
    await holding.opened;
    await waitFor(() => holding.first !== undefined);
    const wide = (v: number) => ({ ...ev(v), data: { n: String(v), pad: "x".repeat(5000) } });
    for (let i = 0; i < 900; i += 100) adapter.push(...Array.from({ length: 100 }, (_, j) => wide(i + j + 1)));
    await waitFor(() => gateway.status().topics[0]?.buffered === 900);
    const stream = connect(`${url}&lastEventId=${holding.first}`);
    await waitFor(() => stream.messages.length === 900);
    adapter.push(ev(901));
    await waitFor(() => stream.messages.length === 901);
    expect(stream.messages.map((m) => Number(m.version))).toEqual(Array.from({ length: 901 }, (_, i) => i + 1));
  });

  it("sends each event as {id, event}, the same ids SSE uses, and resumes after lastEventId", async () => {
    const adapter = new CountingAdapter();
    const { gateway, url } = serve({}, adapter);
    const first = connect(url);
    await first.opened;
    adapter.push(ev(1), ev(2));
    await waitFor(() => first.messages.length === 2);
    expect(first.messages.map((m) => m.version)).toEqual([1n, 2n]);
    expect(gateway.status().connections).toBe(1);
    first.ws.close();
    await waitFor(() => gateway.status().connections === 0);
    adapter.push(ev(3));
    await waitFor(() => gateway.status().topics[0]!.buffered === 3);
    const again = connect(`${url}&lastEventId=${first.messages[0]!.id}`);
    await again.opened;
    await waitFor(() => again.messages.length === 2);
    expect(again.messages.map((m) => m.version)).toEqual([2n, 3n]);
  });

  it("opens with the id it starts after, so a socket that saw no event can still resume", async () => {
    const adapter = new CountingAdapter();
    const { url } = serve({}, adapter);
    const quiet = connect(url);
    await quiet.opened;
    await waitFor(() => quiet.first !== undefined);
    quiet.ws.close();
    adapter.push(ev(1));
    const back = connect(`${url}&lastEventId=${quiet.first}`);
    await back.opened;
    await waitFor(() => back.messages.length === 1);
    expect(back.messages[0]!.version).toBe(1n);
  });

  it("refuses a resume point no longer held with 410 before upgrading", async () => {
    const { url, http } = serve();
    const refused = connect(`${url}&lastEventId=ffffffff:1`);
    await expect(refused.opened).rejects.toThrow();
    expect((await fetch(`${http}&lastEventId=ffffffff:1`)).status).toBe(410);
  });

  it("refuses an Origin not allowed and not the gateway's own host", async () => {
    const { url, http } = serve({ allowOrigins: ["https://app.example"] });
    await expect(connect(url, { origin: "https://evil.example" }).opened).rejects.toThrow();
    expect((await fetch(http, { headers: { origin: "https://evil.example" } })).status).toBe(403);
    await connect(url, { origin: "https://app.example" }).opened;
    const host = new URL(url).host;
    await connect(url, { origin: `http://${host}` }).opened;
  });

  it("needs the token when one is set", async () => {
    const { url, http } = serve({ token: "s3cret" });
    await expect(connect(url).opened).rejects.toThrow();
    expect((await fetch(http)).status).toBe(401);
    await connect(`${url}&access_token=s3cret`).opened;
  });

  it("sends the end and closes 1011 when the topic's poller gives up", async () => {
    const { url } = serve({ pollInterval: 1 }, {
      fetchEvents: async () => Promise.reject(new StreamdNetworkError("down")),
    });
    const socket = connect(url);
    await socket.opened;
    await waitFor(() => socket.closed !== undefined, 5000);
    expect(socket.closed!.code).toBe(1011);
    expect(socket.messages).toEqual([{ end: "Polling failed (1/1): down" }]);
  });

  it("counts open sockets under transport=\"websocket\" in metrics", async () => {
    const { gateway, url } = serve();
    const socket = connect(url);
    await socket.opened;
    await waitFor(() => socket.first !== undefined);
    expect(gateway.metrics()).toContain('streamd_gateway_streams{transport="websocket"} 1\n');
    expect(gateway.metrics()).toContain('streamd_gateway_streams{transport="sse"} 0\n');
    socket.ws.close();
    await waitFor(() => gateway.metrics().includes('streamd_gateway_streams{transport="websocket"} 0\n'));
  });

  it("closes every socket on close()", async () => {
    const { gateway, url } = serve();
    const socket = connect(url);
    await socket.opened;
    gateway.close();
    await waitFor(() => socket.closed !== undefined);
    expect(socket.closed!.code).toBe(1001);
  });
});
