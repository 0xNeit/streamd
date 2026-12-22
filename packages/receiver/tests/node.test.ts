import { afterEach, describe, expect, it } from "bun:test";
import { createServer } from "node:http";
import type { IncomingMessage, Server, ServerResponse } from "node:http";
import { connect } from "node:net";
import type { AddressInfo } from "node:net";
import { serializeEvent, signWebhook } from "@streamd/core";
import type { StreamdEvent } from "@streamd/core";
import { toNodeHandler } from "../src/node.js";
import { createReceiver } from "../src/receiver.js";

const SECRET = "test-secret";
const ev = (version: bigint): StreamdEvent => ({ type: "0x1::m::E", data: { n: "1" }, version, sequenceNumber: 0n, eventIndex: 0 });
const BODY = `[${serializeEvent(ev(1n))},${serializeEvent(ev(2n))}]`;

let server: Server | undefined;
afterEach(() => void server?.close());

type Before = (req: IncomingMessage) => Promise<void> | void;

async function listen(maxBodyBytes?: number, before?: Before) {
  const seen: bigint[] = [];
  const requests: Request[] = [];
  const rejections: unknown[] = [];
  const handler = toNodeHandler(
    createReceiver({
      secret: SECRET,
      onEvents: (events, request) => {
        requests.push(request);
        seen.push(...events.map((e) => e.version));
      },
      ...(maxBodyBytes !== undefined && { maxBodyBytes }),
    }),
  );
  let received = 0;
  let settled = 0;
  server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    await before?.(req);
    await handler(req, res).catch((err) => rejections.push(err));
    received = req.socket.bytesRead;
    settled++;
  });
  await new Promise<void>((resolve) => server!.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return { url: `http://127.0.0.1:${port}/hook?a=1`, port, seen, requests, rejections, bytesRead: () => received, settled: () => settled };
}

const post = async (url: string, body: string, secret = SECRET) =>
  fetch(url, { method: "POST", headers: { "content-type": "application/json", "x-streamd-signature": await signWebhook(body, secret) }, body });

describe("toNodeHandler", () => {
  const drain = async (req: IncomingMessage) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    return Buffer.concat(chunks);
  };

  it("delivers events, dropping a repeat, with the request's path and headers", async () => {
    const s = await listen();
    expect((await post(s.url, BODY)).status).toBe(204);
    expect((await post(s.url, BODY)).status).toBe(204);
    expect(s.seen).toEqual([1n, 2n]);
    expect(new URL(s.requests[0]!.url).search).toBe("?a=1");
    expect(s.requests[0]!.headers.get("content-type")).toBe("application/json");
  });

  it("takes a body of many chunks whole", async () => {
    const s = await listen();
    const body = `[${Array.from({ length: 20_000 }, (_, i) => serializeEvent(ev(BigInt(i)))).join(",")}]`;
    expect(body.length).toBeGreaterThan(1_000_000);
    expect((await post(s.url, body)).status).toBe(204);
    expect(s.seen).toHaveLength(20_000);
  });

  it("passes the receiver's refusals through", async () => {
    const s = await listen();
    expect((await post(s.url, BODY, "wrong")).status).toBe(401);
    const get = await fetch(s.url);
    expect([get.status, get.headers.get("allow")]).toEqual([405, "POST"]);
    expect(s.seen).toEqual([]);
  });

  it("answers 413 while a chunked body is still arriving, reading little past the limit", async () => {
    const s = await listen(1000);
    const socket = connect(s.port, "127.0.0.1");
    let answer = "";
    socket.on("data", (d) => void (answer += d.toString()));
    socket.on("error", () => {});
    const closed = new Promise<void>((resolve) => socket.on("close", () => resolve()));
    socket.write("POST /hook HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\n\r\n");
    const chunk = `1000\r\n${"x".repeat(4096)}\r\n`;
    // Never ends the body: only an answer sent before its end can close the connection.
    const timer = setInterval(() => socket.writable && socket.write(chunk), 2);
    await closed;
    clearInterval(timer);
    expect(answer).toStartWith("HTTP/1.1 413");
    expect(answer.toLowerCase()).toContain("connection: close");
    expect(s.bytesRead()).toBeLessThan(200_000);
  });

  it("lets a client that is still sending read the refusal", async () => {
    const s = await listen(1000);
    const body = "x".repeat(3_000_000);
    const statuses: number[] = [];
    for (let i = 0; i < 10; i++) statuses.push((await fetch(s.url, { method: "POST", headers: { "content-type": i % 2 ? "text/plain" : "application/json" }, body })).status);
    expect(statuses).toEqual([413, 415, 413, 415, 413, 415, 413, 415, 413, 415]);
  });

  it("answers an empty body drained before it, and returns once the client has gone", async () => {
    const s = await listen(undefined, async (req) => void (await drain(req)));
    const raw = (tail: string) => {
      const socket = connect(s.port, "127.0.0.1");
      socket.on("error", () => {});
      socket.write(`POST /hook HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-type: application/json\r\n${tail}`);
      return socket;
    };
    let answer = "";
    const socket = raw("transfer-encoding: chunked\r\n\r\n0\r\n\r\n");
    socket.on("data", (d) => void (answer += d.toString()));
    await new Promise<void>((resolve) => socket.on("close", () => resolve()));
    expect(answer).toStartWith("HTTP/1.1 500");
    server!.close();
    const gone = await listen(undefined, () => Bun.sleep(100));
    const leaving = connect(gone.port, "127.0.0.1");
    leaving.on("error", () => {});
    leaving.write("POST /hook HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\ncontent-length: 500\r\n\r\n[");
    await Bun.sleep(30);
    leaving.destroy();
    const deadline = Date.now() + 3000;
    while (gone.settled() === 0 && Date.now() < deadline) await Bun.sleep(5);
    expect([gone.settled(), gone.seen, gone.rejections]).toEqual([1, [], []]);
  });

  it("keeps the request's origin its own, whatever host the target names", async () => {
    const s = await listen();
    const headers = `host: evil.test\r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: ${Buffer.byteLength(BODY)}\r\nx-streamd-signature: ${await signWebhook(BODY, SECRET)}`;
    const socket = connect(s.port, "127.0.0.1");
    socket.on("error", () => {});
    socket.resume();
    socket.write(`POST //evil.test/x?b=2 HTTP/1.1\r\n${headers}\r\n\r\n${BODY}`);
    await new Promise<void>((resolve) => socket.on("close", () => resolve()));
    expect(s.requests.map((r) => r.url)).toEqual(["http://localhost/x?b=2"]);
  });

  it("survives a client that disconnects mid-body, handling nothing", async () => {
    const s = await listen();
    const socket = connect(s.port, "127.0.0.1");
    socket.on("error", () => {});
    socket.write("POST /hook HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\ncontent-length: 500\r\n\r\n[");
    await Bun.sleep(20);
    socket.destroy();
    const deadline = Date.now() + 3000;
    while (s.settled() === 0 && Date.now() < deadline) await Bun.sleep(5);
    expect([s.settled(), s.seen, s.rejections]).toEqual([1, [], []]);
    expect((await post(s.url, BODY)).status).toBe(204);
  });

  it("uses a body express.raw() kept, and refuses one a parser consumed", async () => {
    const kept = await listen(undefined, async (req) => void Object.assign(req, { body: await drain(req) }));
    expect((await post(kept.url, BODY)).status).toBe(204);
    expect(kept.seen).toEqual([1n, 2n]);
    server!.close();
    const parsed = await listen(undefined, async (req) => void Object.assign(req, { body: JSON.parse((await drain(req)).toString()) }));
    const refused = await post(parsed.url, BODY);
    expect([refused.status, await refused.text()]).toEqual([500, "the body was already read: mount this handler before any body parser"]);
    expect(parsed.seen).toEqual([]);
  });

  it("answers 500 when the receiver itself rejects", async () => {
    const handler = toNodeHandler(() => Promise.reject(new Error("secret detail")));
    server = createServer((req, res) => void handler(req, res));
    await new Promise<void>((resolve) => server!.listen(0, "127.0.0.1", resolve));
    const res = await post(`http://127.0.0.1:${(server.address() as AddressInfo).port}/`, BODY);
    expect([res.status, await res.text()]).toEqual([500, "delivery failed"]);
  });
});
