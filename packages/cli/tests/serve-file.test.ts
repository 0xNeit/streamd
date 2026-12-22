import { afterAll, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { StreamdClient, serializeEvent } from "@streamd/core";
import type { StreamdEvent } from "@streamd/core";
import { GatewayAdapter } from "@streamd/gateway";

const MAIN = fileURLToPath(new URL("../src/main.ts", import.meta.url));
const TYPE = "0x1::coin::DepositEvent";
const OTHER = "0x1::coin::WithdrawEvent";
const dir = mkdtempSync(join(tmpdir(), "streamd-serve-file-"));
afterAll(() => rmSync(dir, { recursive: true, force: true }));

const ev = (version: number, type = TYPE): StreamdEvent => ({
  type, data: { n: String(version) }, version: BigInt(version), sequenceNumber: 0n, eventIndex: 0,
});

function file(name: string, text: string): string {
  const path = join(dir, name);
  writeFileSync(path, text);
  return path;
}

function start(path: string) {
  // The CLI takes no port 0, so a free one is found first.
  const probe = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: () => new Response() });
  const { port } = probe;
  void probe.stop(true);
  return Bun.spawn([process.execPath, MAIN, "serve", "--from-file", path, "--listen", `127.0.0.1:${port}`, "--poll-interval", "20"], {
    stdout: "pipe",
    stderr: "pipe",
    env: { ...process.env, STREAMD_GATEWAY_TOKEN: "" },
  });
}

/** Reads `stream` until `done` accepts the text so far. */
async function until(stream: ReadableStream<Uint8Array>, done: (text: string) => boolean): Promise<string> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let text = "";
  while (!done(text)) {
    const chunk = await reader.read();
    if (chunk.done) break;
    text += decoder.decode(chunk.value, { stream: true });
  }
  reader.releaseLock();
  return text;
}

describe("serve --from-file", () => {
  it("serves the file over SSE, WebSocket and GatewayAdapter, and exits 0 on SIGTERM", async () => {
    // Out of order and with a repeat, as a resumed tail leaves it.
    const lines = [ev(3), ev(1), ev(2, OTHER), ev(3)].map(serializeEvent).join("\n");
    const child = start(file("events.jsonl", `${lines}\n`));
    try {
      const ready = await until(child.stderr, (text) => text.includes("\n"));
      const url = /http:\/\/\S+/.exec(ready)![0];
      const query = `descriptor=${encodeURIComponent(JSON.stringify({ kind: "module", eventType: TYPE }))}`;

      const abort = new AbortController();
      const sse = await fetch(`${url}/v1/events?${query}`, { signal: abort.signal });
      const text = await until(sse.body!, (t) => t.split("data: ").length > 2);
      expect(text.match(/"version":"\d+"/g)).toEqual(['"version":"1"', '"version":"3"']);
      abort.abort();

      const other = `descriptor=${encodeURIComponent(JSON.stringify({ kind: "module", eventType: OTHER }))}`;
      const socket = new WebSocket(`${url.replace("http", "ws")}/v1/ws?${other}`);
      const version = await new Promise((resolve, reject) => {
        socket.onerror = reject;
        socket.onmessage = (m) => {
          const body = JSON.parse(String(m.data)) as { event?: { version: string } };
          if (body.event !== undefined) resolve(body.event.version);
        };
      });
      expect(version).toBe("2");
      socket.close();

      const client = new StreamdClient({ adapter: new GatewayAdapter({ url }) });
      const events = await client.getEvents({ kind: "module", eventType: [TYPE, OTHER] }, { fromVersion: 2n, toVersion: "head" });
      expect(events.map((e) => e.version)).toEqual([2n, 3n]);
      client.destroy();
    } finally {
      child.kill("SIGTERM");
    }
    expect(await child.exited).toBe(0);
  });

  it("feeds a forward of a closed range, and a grouped tail, through --gateway", async () => {
    const child = start(file("range.jsonl", [ev(1), ev(2), ev(3), { ...ev(3), eventIndex: 1 }].map(serializeEvent).join("\n")));
    const bodies: { version: string }[][] = [];
    const hook = Bun.serve({ hostname: "127.0.0.1", port: 0, fetch: async (r) => (bodies.push((await r.json()) as { version: string }[]), new Response()) });
    const cli = (...args: string[]) => Bun.spawn([process.execPath, MAIN, ...args], { stdout: "pipe", stderr: "pipe", env: { ...process.env, STREAMD_GATEWAY_TOKEN: "" } });
    try {
      const url = /http:\/\/\S+/.exec(await until(child.stderr, (text) => text.includes("\n")))![0];
      const to = `http://127.0.0.1:${hook.port}/`;
      const forward = cli("forward", "--gateway", url, "--to", to, "--from-version", "1", "--to-version", "2", TYPE);
      const [err, code] = await Promise.all([new Response(forward.stderr).text(), forward.exited]);
      expect([code, err]).toEqual([0, expect.not.stringContaining("cannot")]);
      expect(bodies.flat().map((e) => e.version)).toEqual(["1", "2"]);
      const tail = cli("tail", "--gateway", url, "--by-transaction", "--limit", "3", "--from-version", "1", TYPE);
      const out = await new Response(tail.stdout).text();
      expect(out.trim().split("\n").map((line) => (JSON.parse(line) as { events: unknown[] }).events.length)).toEqual([1, 1, 2]);
    } finally {
      child.kill("SIGTERM");
      await hook.stop(true);
    }
  });

  it.each([
    ["a line it cannot read", () => file("bad.jsonl", `${serializeEvent(ev(1))}\nnot json\n`), /cannot serve .*bad\.jsonl: Line 2: /],
    ["a missing file", () => join(dir, "none.jsonl"), /cannot serve .*none\.jsonl: ENOENT/],
  ] as [string, () => string, RegExp][])("exits 1 on %s before listening", async (_name, path, pattern) => {
    const child = start(path());
    const [err, code] = await Promise.all([new Response(child.stderr).text(), child.exited]);
    expect(code).toBe(1);
    expect(err).toMatch(pattern);
    expect(err).not.toContain("listening");
  });
});
