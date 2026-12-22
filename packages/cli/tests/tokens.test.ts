import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "bun:test";
import { MemoryAdapter, StreamdClient } from "@streamd/core";
import { runServe } from "../src/serve.js";
import { parseTokens } from "../src/tokens.js";

const TOKEN = "s3cret-s3cret-s3cret";
const entry = { name: "page", token: TOKEN, scopes: ["streams"] };

describe("parseTokens", () => {
  it("reads each token and its scopes", () => {
    const tokens = [entry, { name: "ops", token: `${TOKEN}2`, scopes: ["fetch", "webhooks"] }];
    expect(parseTokens(JSON.stringify({ tokens }))).toEqual(tokens as never);
  });

  it.each([
    [`{"tokens":[{"token":"${TOKEN}"`, "not JSON"],
    ["{}", "expected"],
    [JSON.stringify({ tokens: [] }), "expected"],
    [JSON.stringify({ tokens: [TOKEN] }), "tokens[0] must be an object"],
    [JSON.stringify({ tokens: [{ ...entry, scope: "all" }] }), "tokens[0] takes only"],
    [JSON.stringify({ tokens: [entry, entry] }), 'tokens[1]: "name"'],
    [JSON.stringify({ tokens: [{ ...entry, token: "short" }] }), 'tokens[0]: "token" must be at least 16'],
    [JSON.stringify({ tokens: [{ ...entry, token: `${TOKEN} ` }] }), 'tokens[0]: "token"'],
    [JSON.stringify({ tokens: [{ ...entry, scopes: [] }] }), 'tokens[0]: "scopes"'],
    [JSON.stringify({ tokens: [{ ...entry, scopes: ["status"] }] }), 'tokens[0]: "scopes"'],
  ])("refuses %#, never showing a token", (text, message) => {
    let error: unknown;
    try {
      parseTokens(text);
    } catch (err) {
      error = err;
    }
    expect((error as Error).message).toContain(message);
    expect((error as Error).message).not.toContain("s3cret");
  });
});

describe("runServe --token-file", () => {
  it("asks for the file's tokens, on their routes only", async () => {
    const dir = mkdtempSync(join(tmpdir(), "streamd-tokens-"));
    const tokenFile = join(dir, "t.json");
    writeFileSync(tokenFile, JSON.stringify({ tokens: [{ ...entry, scopes: ["fetch"] }] }));
    const adapter = new MemoryAdapter([]);
    const client = new StreamdClient({ adapter });
    const stop = new AbortController();
    const lines: string[] = [];
    try {
      const running = runServe(
        { network: "mainnet", listen: { host: "127.0.0.1", port: 0 }, tokenFile },
        { client, adapter, error: (line) => void lines.push(line), signal: stop.signal },
      );
      const base = /http:\S+/.exec(lines[0]!)![0];
      const head = async (token?: string) =>
        (await fetch(`${base}/v1/head`, {
          method: "POST",
          headers: { "content-type": "application/json", ...(token !== undefined && { authorization: `Bearer ${token}` }) },
          body: JSON.stringify({ descriptor: { kind: "module", eventType: "0x1::a::B" } }),
        })).status;
      expect([await head(), await head(TOKEN)]).toEqual([401, 200]);
      expect((await fetch(`${base}/v1/status`, { headers: { authorization: `Bearer ${TOKEN}` } })).status).toBe(403);
      stop.abort();
      expect(await running).toBe(0);
    } finally {
      stop.abort();
      client.destroy();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
