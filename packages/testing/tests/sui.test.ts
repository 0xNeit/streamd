import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Ed25519Keypair } from "@mysten/sui/keypairs/ed25519";
import { StreamdError, StreamdTimeoutError } from "@streamd/core";
import { SuiClient } from "@streamd/sui";
import { parseSuiBuild, startSuiLocalnet } from "../src/sui.js";

const FAKE = new URL("./fixtures/fake-sui.ts", import.meta.url).pathname;

let dir: string;
beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), "streamd-sui-log-"));
  process.env.FAKE_SUI_LOG = join(dir, "log.json");
});
afterEach(async () => {
  delete process.env.FAKE_SUI;
  delete process.env.FAKE_SUI_LOG;
  await rm(dir, { recursive: true, force: true });
});

const logged = async () => JSON.parse(await readFile(join(dir, "log.json"), "utf8")) as { args: string[]; config: string; temp: string; yaml: string };
const answers = (url: string) => fetch(url).then(() => true, () => false);

describe("startSuiLocalnet", () => {
  it("starts on its own ports and config directory, never the user's, and stop() removes both", async () => {
    const localnet = await startSuiLocalnet({ cli: FAKE });
    const { args, config, temp, yaml } = await logged();
    try {
      expect(localnet.client).toBeInstanceOf(SuiClient);
      expect(args).toEqual(["start", "--force-regenesis", `--with-faucet=${new URL(localnet.faucetUrl).host}`, "--fullnode-rpc-port", new URL(localnet.rpcUrl).port]);
      expect(config).toStartWith(tmpdir());
      expect(config).not.toStartWith(join(homedir(), ".sui"));
      expect(dirname(temp)).toBe(dirname(config));
      expect(yaml).toContain(`rpc: "${localnet.rpcUrl}"`);
    } finally {
      // The fake ignores SIGINT, as the real CLI does, so only SIGTERM ends this quickly.
      const started = performance.now();
      await localnet.stop();
      expect(performance.now() - started).toBeLessThan(5000);
    }
    await localnet.stop();
    expect(existsSync(dirname(config))).toBe(false);
    expect(await answers(localnet.faucetUrl)).toBe(false);
  });

  it("rejects with the CLI's output when it exits, and names a missing one", async () => {
    process.env.FAKE_SUI = "exit";
    await expect(startSuiLocalnet({ cli: FAKE })).rejects.toThrow(/exited before it was ready:\nAddress already in use/);
    expect(existsSync(dirname((await logged()).config))).toBe(false);
    await expect(startSuiLocalnet({ cli: "/no/such/sui" })).rejects.toThrow('The sui CLI was not found at "/no/such/sui"');
  });

  it("gives up on a network that is never ready, leaving nothing behind", async () => {
    process.env.FAKE_SUI = "never";
    await expect(startSuiLocalnet({ cli: FAKE, readyTimeout: 800 })).rejects.toThrow(StreamdTimeoutError);
    expect(existsSync(dirname((await logged()).config))).toBe(false);
    await expect(startSuiLocalnet({ cli: FAKE, readyTimeout: 0 })).rejects.toThrow(/readyTimeout/);
  });

  it("reports a faucet that refuses, and what publish cannot use", async () => {
    await using localnet = await startSuiLocalnet({ cli: FAKE });
    await expect(localnet.fundedAccount()).rejects.toThrow(/The faucet refused: 200 .*no money/);
    const account = new Ed25519Keypair();
    await expect(localnet.publish("pkg", {} as never)).rejects.toThrow(/publish needs `account`/);
    await expect(localnet.publish("pkg", { account, buildEnv: "--force" })).rejects.toThrow(/Not a Move.toml environment name/);
    process.env.FAKE_SUI = "compile-error";
    await expect(localnet.publish("pkg", { account })).rejects.toThrow(/Compiling pkg failed:\nerror\[E03002\]: unbound module/);
    process.env.FAKE_SUI = "bad-build";
    await expect(localnet.publish("pkg", { account, buildEnv: "mainnet" })).rejects.toThrow(/no modules in base64/);
    const { args, config, yaml } = await logged();
    expect(args).toEqual(["move", "build", "--dump-bytecode-as-base64", "--path", "pkg", "--build-env", "mainnet"]);
    expect(config).toStartWith(tmpdir());
    expect(yaml).toContain('active_env: "mainnet"');
  });
});

describe("parseSuiBuild", () => {
  it("takes the last line, past anything the CLI printed first", () => {
    expect(parseSuiBuild('Create a config? [Y/n]\n{"modules":["oRzrCw=="],"dependencies":["0x1"],"digest":[1]}\n')).toEqual({ modules: ["oRzrCw=="], dependencies: ["0x1"] });
  });

  it.each(["", "not json", "null", "[]", '{"modules":[],"dependencies":[]}', '{"modules":["!"],"dependencies":[]}', '{"modules":["oRzrCw=="]}', '{"modules":["oRzrCw=="],"dependencies":["x"]}'])(
    "refuses %p",
    (text) => {
      expect(() => parseSuiBuild(text)).toThrow(StreamdError);
    },
  );
});
