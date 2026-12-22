import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SuiGrpcClient } from "@mysten/sui/grpc";
import { Ed25519Keypair } from "@mysten/sui/keypairs/ed25519";
import { Transaction } from "@mysten/sui/transactions";
import { StreamdError, toStreamdError } from "@streamd/core";
import { SuiClient, type SuiClientConfig } from "@streamd/sui";
import { freePorts } from "./config.js";
import { startNode } from "./process.js";
import { oneAtATime, run } from "./publish.js";

export interface SuiLocalnetOptions {
  /** The `sui` CLI to run (default `"sui"`, found on `PATH`). */
  cli?: string;
  /** How long to wait for the network and faucet, in ms (default 60000). */
  readyTimeout?: number;
  /** Config for `client`; `defaultPollInterval` is 100 unless given. */
  client?: Omit<SuiClientConfig, "sui">;
}

export interface SuiPublishOptions {
  /** The account that publishes, pays for it and receives the package's `UpgradeCap`. */
  account: Ed25519Keypair;
  /** The `Move.toml` environment to resolve dependencies for (default `"testnet"`, which every package has). */
  buildEnv?: string;
}

export interface SuiPublishResult {
  /** The transaction's digest. */
  transactionHash: string;
  packageId: string;
}

/** A local Sui network to test against. */
export interface SuiLocalnet {
  /** The node's gRPC endpoint. */
  readonly rpcUrl: string;
  readonly faucetUrl: string;
  readonly sui: SuiGrpcClient;
  readonly client: SuiClient;
  /** A new account holding the 1000 SUI the faucet gives. */
  fundedAccount(): Promise<Ed25519Keypair>;
  /** Compiles the package with the CLI and publishes it from `account`, resolving once committed. */
  publish(packageDir: string, options: SuiPublishOptions): Promise<SuiPublishResult>;
  /** Destroys `client`, stops the network and removes its directory. Idempotent. */
  stop(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}

/** What `sui move build --dump-bytecode-as-base64` prints. */
export interface SuiBuild {
  modules: string[];
  dependencies: string[];
}

const DEFAULT_READY_TIMEOUT = 60_000;
const STOP_GRACE = 20_000;
const BASE64 = /^(?:[A-Za-z0-9+/]{4})+(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;
const OBJECT_ID = /^0x[0-9a-fA-F]{1,64}$/;
const BUILD_ENV = /^[A-Za-z0-9_][A-Za-z0-9_-]*$/;
const ASYNC_DISPOSE: typeof Symbol.asyncDispose =
  Symbol.asyncDispose ?? (Symbol.for("Symbol.asyncDispose") as typeof Symbol.asyncDispose);

/**
 * A client config holding no key, whose one environment is this network. The
 * CLI needs one to build a package, and reads dependencies from its `rpc`.
 */
function clientConfig(dir: string, env: string, rpcUrl: string): string {
  return [
    "keystore:",
    `  File: ${JSON.stringify(join(dir, "sui.keystore"))}`,
    "envs:",
    `  - alias: ${JSON.stringify(env)}`,
    `    rpc: ${JSON.stringify(rpcUrl)}`,
    "    ws: ~",
    "    basic_auth: ~",
    `active_env: ${JSON.stringify(env)}`,
    "active_address: ~",
    "",
  ].join("\n");
}

async function configDir(dir: string, env: string, rpcUrl: string): Promise<string> {
  await mkdir(dir, { recursive: true });
  await writeFile(join(dir, "sui.keystore"), "[]");
  await writeFile(join(dir, "client.yaml"), clientConfig(dir, env, rpcUrl));
  return dir;
}

/** Takes the modules and dependencies from the CLI's output, whose last line is the JSON. */
export function parseSuiBuild(stdout: string): SuiBuild {
  let json: { modules?: unknown; dependencies?: unknown } | null;
  try {
    json = JSON.parse(stdout.trim().split("\n").at(-1)!) as typeof json;
  } catch (err) {
    throw new StreamdError("The sui CLI printed no readable build", err);
  }
  const listOf = (value: unknown, pattern: RegExp): value is string[] =>
    Array.isArray(value) && value.every((v) => typeof v === "string" && pattern.test(v));
  if (!listOf(json?.modules, BASE64) || json.modules.length === 0) throw new StreamdError("The sui CLI's build has no modules in base64");
  if (!listOf(json.dependencies, OBJECT_ID)) throw new StreamdError("The sui CLI's build has no list of dependency ids");
  return { modules: json.modules, dependencies: json.dependencies };
}

/**
 * Starts a local Sui network with the installed `sui` CLI, fresh each time,
 * and resolves once its faucet is ready. It runs on free ports with its own
 * config directory, so several can run at once and the CLI never touches the
 * user's `~/.sui`.
 *
 * Lookups by digest, simulations, balances and `expectEvents` work on any
 * recent CLI. Following or querying events needs the node to serve
 * `ListEvents`, which `sui start` does from 1.77.
 */
export async function startSuiLocalnet(options: SuiLocalnetOptions = {}): Promise<SuiLocalnet> {
  const cli = options.cli ?? "sui";
  const readyTimeout = options.readyTimeout ?? DEFAULT_READY_TIMEOUT;
  if (!Number.isFinite(readyTimeout) || readyTimeout <= 0) {
    throw new StreamdError(`readyTimeout must be a positive number of ms, got ${String(readyTimeout)}`);
  }
  const [rpc, faucet] = (await freePorts(2)) as [number, number];
  const rpcUrl = `http://127.0.0.1:${rpc}`;
  const faucetUrl = `http://127.0.0.1:${faucet}`;
  const dir = await mkdtemp(join(tmpdir(), "streamd-sui-"));
  const remove = () => rm(dir, { recursive: true, force: true });
  try {
    const temp = join(dir, "tmp");
    await mkdir(temp);
    // The network keeps its database under TMPDIR, so it goes with the directory.
    const env = { ...process.env, SUI_CONFIG_DIR: await configDir(join(dir, "config"), "testnet", rpcUrl), TMPDIR: temp };
    const args = ["start", "--force-regenesis", `--with-faucet=127.0.0.1:${faucet}`, "--fullnode-rpc-port", String(rpc)];
    const node = await startNode(cli, args, `${faucetUrl}/`, readyTimeout, STOP_GRACE, {
      name: "sui",
      // Left running by SIGINT when it is not a terminal's foreground process.
      stopSignal: "SIGTERM",
      ready: async (response) => response.ok,
      env,
    });
    try {
      return new RunningSuiLocalnet(rpcUrl, faucetUrl, cli, dir, options.client, async () => {
        await node.stop();
        await remove();
      });
    } catch (err) {
      await node.stop();
      throw err;
    }
  } catch (err) {
    await remove();
    throw err;
  }
}

class RunningSuiLocalnet implements SuiLocalnet {
  readonly sui: SuiGrpcClient;
  readonly client: SuiClient;
  private stopped: Promise<void> | undefined;

  constructor(
    readonly rpcUrl: string,
    readonly faucetUrl: string,
    private readonly cli: string,
    private readonly dir: string,
    config: SuiLocalnetOptions["client"],
    private readonly shutdown: () => Promise<void>,
  ) {
    this.sui = new SuiGrpcClient({ network: "localnet", baseUrl: rpcUrl });
    this.client = new SuiClient({ ...config, defaultPollInterval: config?.defaultPollInterval ?? 100, sui: this.sui });
  }

  async fundedAccount(): Promise<Ed25519Keypair> {
    const account = new Ed25519Keypair();
    try {
      const response = await fetch(`${this.faucetUrl}/v2/gas`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ FixedAmountRequest: { recipient: account.toSuiAddress() } }),
      });
      const text = await response.text();
      const digest = response.ok ? fundingDigest(text) : undefined;
      if (digest === undefined) throw new StreamdError(`The faucet refused: ${response.status} ${text.slice(0, 200)}`);
      await this.sui.waitForTransaction({ digest });
    } catch (err) {
      throw toStreamdError(err, "faucet funding");
    }
    return account;
  }

  async publish(packageDir: string, options: SuiPublishOptions): Promise<SuiPublishResult> {
    const account = options?.account;
    if (typeof account?.toSuiAddress !== "function") throw new StreamdError("publish needs `account`, a keypair to publish from");
    const buildEnv = options.buildEnv ?? "testnet";
    if (!BUILD_ENV.test(buildEnv)) throw new StreamdError(`Not a Move.toml environment name: ${JSON.stringify(buildEnv)}`);
    const { modules, dependencies } = await oneAtATime(packageDir, async () => {
      const env = { ...process.env, SUI_CONFIG_DIR: await configDir(join(this.dir, `build-${buildEnv}`), buildEnv, this.rpcUrl) };
      const args = ["move", "build", "--dump-bytecode-as-base64", "--path", packageDir, "--build-env", buildEnv];
      return parseSuiBuild(await run(this.cli, args, `Compiling ${packageDir} failed`, { name: "sui", env }));
    });
    const transaction = new Transaction();
    const [cap] = transaction.publish({ modules, dependencies });
    transaction.transferObjects([cap!], account.toSuiAddress());
    try {
      const sent = await account.signAndExecuteTransaction({ transaction, client: this.sui });
      const { digest } = (sent.Transaction ?? sent.FailedTransaction)!;
      // Rejects with the chain's reason when the publish failed.
      await this.client.eventsOf(digest);
      const done = await this.sui.waitForTransaction({ digest, include: { effects: true } });
      const written = done.Transaction?.effects.changedObjects.find((object) => object.outputState === "PackageWrite");
      if (written === undefined) throw new StreamdError(`Publishing ${packageDir} wrote no package`);
      return { transactionHash: digest, packageId: written.objectId };
    } catch (err) {
      throw toStreamdError(err, `publishing ${packageDir}`);
    }
  }

  stop(): Promise<void> {
    this.stopped ??= (async () => {
      this.client.destroy();
      await this.shutdown();
    })();
    return this.stopped;
  }

  [ASYNC_DISPOSE](): Promise<void> {
    return this.stop();
  }
}

/** The digest of the transaction that paid, or undefined for any other answer. */
function fundingDigest(text: string): string | undefined {
  try {
    const body = JSON.parse(text) as { status?: unknown; coins_sent?: { transferTxDigest?: unknown }[] };
    const digest = body.coins_sent?.[0]?.transferTxDigest;
    return body.status === "Success" && typeof digest === "string" ? digest : undefined;
  } catch {
    return undefined;
  }
}
