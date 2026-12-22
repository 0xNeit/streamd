import { closeSync, fsyncSync, openSync, readFileSync, renameSync, rmSync, writeSync } from "node:fs";
import { StreamdError, StreamdNetworkError, deliver, isObject, redactSecrets, serializeEvent, webhookSink } from "@streamd/core";
import type { DeliverySink, EventDescriptor, StreamdClient, Subscription } from "@streamd/core";
import { checkTarget, parseTarget } from "./targets.js";
import { describe as message } from "./topics.js";
import type { Lookup } from "./targets.js";
import { parseDescriptor, toJson } from "./wire.js";

export type WebhookState = "active" | "failed";

/** A registered webhook as the API reports it: everything but its secret. */
export interface WebhookView {
  id: string;
  url: string;
  descriptor: EventDescriptor;
  status: WebhookState;
  /** ISO 8601. */
  createdAt: string;
  /** The head when it was registered, where it starts until a cursor is saved. */
  fromVersion: bigint;
  /** The position after the last acknowledged page; absent until the first is saved. */
  cursor?: string;
  /** Events acknowledged, redeliveries included. */
  delivered: number;
  /** Why the webhook failed, while it is `failed`. */
  lastError?: string;
  /** ISO 8601: when POSTs start being signed with the secret `rotate` returned; absent once they are. */
  secretChangesAt?: string;
}

/** What the webhook file holds per webhook. */
interface WebhookRecord extends WebhookView {
  secret: string;
  /** Signs from `secretChangesAt` on; the two are set together. */
  nextSecret?: string;
}

export interface WebhooksOptions {
  client: StreamdClient;
  /** The source's head, read once per registration so its start survives a failure or restart before any cursor. */
  headVersion(descriptor: EventDescriptor): Promise<bigint>;
  /** The JSON file subscriptions and their cursors are kept in, across restarts. */
  file: string;
  /** Let targets resolve to loopback, private and other non-public addresses. */
  allowPrivateTargets?: boolean;
  /** Registered webhooks at once (default: 100). */
  maxWebhooks?: number;
  /** Retries per batch before the webhook is marked failed (default: 5). */
  retries?: number;
  /** Per-request timeout in ms (default: 10000). */
  timeout?: number;
  /** Events per POST; a page larger than this is split (default: the page). */
  batchSize?: number;
  pollInterval?: number;
  /** First retry wait in ms, doubling per attempt (default: 1000). */
  retryDelay?: number;
  lookup?: Lookup;
  /** Delivery failures, polling errors and file write failures, with the webhook's id when there is one. */
  onError?: (message: string, id?: string) => void;
}

interface Running {
  record: WebhookRecord;
  sub?: Subscription;
  controller?: AbortController;
}

const ID = /^[0-9a-f]{16}$/;
const SECRET = /^[0-9a-f]{64}$/;
const VERSION = /^\d{1,20}$/;
/** How long the old secret goes on signing after `rotate`, in seconds: a day by default, thirty at most. */
const DEFAULT_GRACE = 86_400;
const MAX_GRACE = 30 * 86_400;

function hex(bytes: number): string {
  return Array.from(crypto.getRandomValues(new Uint8Array(bytes)), (b) => b.toString(16).padStart(2, "0")).join("");
}

/** Swaps in a rotated secret whose time has come; the file catches up at its next write, or on load. */
function settle(record: WebhookRecord): WebhookRecord {
  if (record.nextSecret !== undefined && Date.parse(record.secretChangesAt!) <= Date.now()) {
    record.secret = record.nextSecret;
    delete record.nextSecret;
    delete record.secretChangesAt;
  }
  return record;
}

function view(record: WebhookRecord): WebhookView {
  const { secret: _secret, nextSecret: _next, ...rest } = settle(record);
  return rest;
}

/** One stored webhook, validated, so a hand-edited or torn file stops the gateway rather than misbehaving. */
function parseRecord(value: unknown, index: number): WebhookRecord {
  const bad = (field: string): never => {
    throw new StreamdError(`webhook ${index}: "${field}" is missing or invalid`);
  };
  if (!isObject(value)) bad("webhook");
  const v = value as Record<string, unknown>;
  if (typeof v.id !== "string" || !ID.test(v.id)) bad("id");
  if (typeof v.secret !== "string" || !SECRET.test(v.secret)) bad("secret");
  if (v.status !== "active" && v.status !== "failed") bad("status");
  if (typeof v.createdAt !== "string") bad("createdAt");
  if (!Number.isSafeInteger(v.delivered) || (v.delivered as number) < 0) bad("delivered");
  if (typeof v.fromVersion !== "string" || !VERSION.test(v.fromVersion)) bad("fromVersion");
  if (v.cursor !== undefined && (typeof v.cursor !== "string" || v.cursor === "")) bad("cursor");
  if (v.lastError !== undefined && typeof v.lastError !== "string") bad("lastError");
  if (v.nextSecret !== undefined && (typeof v.nextSecret !== "string" || !SECRET.test(v.nextSecret))) bad("nextSecret");
  const dated = typeof v.secretChangesAt === "string" && !Number.isNaN(Date.parse(v.secretChangesAt));
  if ((v.nextSecret !== undefined || v.secretChangesAt !== undefined) && !(v.nextSecret !== undefined && dated)) bad("secretChangesAt");
  const record: WebhookRecord = {
    id: v.id as string,
    url: parseTarget(v.url).href,
    descriptor: parseDescriptor(v.descriptor),
    secret: v.secret as string,
    status: v.status as WebhookState,
    createdAt: v.createdAt as string,
    delivered: v.delivered as number,
    fromVersion: BigInt(v.fromVersion as string),
  };
  if (v.cursor !== undefined) record.cursor = v.cursor as string;
  if (v.lastError !== undefined) record.lastError = v.lastError as string;
  if (v.nextSecret !== undefined) {
    record.nextSecret = v.nextSecret as string;
    record.secretChangesAt = v.secretChangesAt as string;
  }
  return record;
}

function load(file: string): WebhookRecord[] {
  let text: string;
  try {
    text = readFileSync(file, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return [];
    throw err;
  }
  try {
    const body: unknown = JSON.parse(text);
    if (!isObject(body) || !Array.isArray(body.webhooks)) throw new StreamdError('expected { "webhooks": [...] }');
    return body.webhooks.map(parseRecord);
  } catch (err) {
    throw new StreamdError(`webhook file ${file}: ${err instanceof Error ? message(err) : String(err)}`);
  }
}

/**
 * The gateway's registered webhooks. Each follows its descriptor with its own
 * cursor and POSTs every page through `deliver`, signed with its secret; the
 * file only ever holds a cursor whose events the target acknowledged, so
 * delivery is at least once across restarts.
 */
export class Webhooks {
  private readonly running = new Map<string, Running>();
  private readonly maxWebhooks: number;
  private closed = false;

  constructor(private readonly options: WebhooksOptions) {
    for (const name of ["maxWebhooks", "timeout", "batchSize"] as const) {
      const value = options[name];
      if (value !== undefined && !(Number.isSafeInteger(value) && value > 0)) {
        throw new StreamdError(`${name} must be a positive integer: ${value}`);
      }
    }
    if (options.retries !== undefined && !(Number.isSafeInteger(options.retries) && options.retries >= 0)) {
      throw new StreamdError(`retries must be a non-negative integer: ${options.retries}`);
    }
    this.maxWebhooks = options.maxWebhooks ?? 100;
    for (const record of load(options.file)) this.running.set(record.id, { record });
    for (const entry of this.running.values()) if (entry.record.status === "active") this.start(entry);
  }

  get size(): number {
    return this.running.size;
  }

  /** Registers `{ url, descriptor }` and starts it at the head; the result is the only place its secret appears. */
  async create(body: unknown): Promise<WebhookView & { secret: string }> {
    if (!isObject(body)) throw new StreamdError("The request body must be an object");
    const url = parseTarget(body.url);
    const descriptor = parseDescriptor(body.descriptor);
    await checkTarget(url, { allowPrivate: this.options.allowPrivateTargets, lookup: this.options.lookup });
    this.reserve();
    const fromVersion = await this.options.headVersion(descriptor);
    this.reserve();
    const record: WebhookRecord = {
      id: hex(8),
      url: url.href,
      descriptor,
      secret: hex(32),
      status: "active",
      createdAt: new Date().toISOString(),
      delivered: 0,
      fromVersion,
    };
    const entry: Running = { record };
    this.running.set(record.id, entry);
    try {
      this.save();
    } catch (err) {
      this.running.delete(record.id);
      throw err;
    }
    this.start(entry);
    return { ...view(record), secret: record.secret };
  }

  /** Throws once closed or full; checked again after each await in `create`. */
  private reserve(): void {
    if (this.closed) throw new StreamdNetworkError("The gateway is closing", 503);
    if (this.running.size >= this.maxWebhooks) {
      throw new StreamdNetworkError(`The gateway holds at most ${this.maxWebhooks} webhooks`, 503);
    }
  }

  list(): WebhookView[] {
    return [...this.running.values()].map((entry) => view(entry.record));
  }

  get(id: string): WebhookView | undefined {
    const entry = this.running.get(id);
    return entry === undefined ? undefined : view(entry.record);
  }

  /** Stops and forgets the webhook; false when there is none. */
  delete(id: string): boolean {
    const entry = this.running.get(id);
    if (entry === undefined) return false;
    this.stop(entry);
    this.running.delete(id);
    try {
      this.save();
    } catch (err) {
      this.running.set(id, entry);
      if (entry.record.status === "active") this.start(entry);
      throw err;
    }
    return true;
  }

  /** Restarts a failed webhook from its saved cursor; an active one is left as it is. */
  resume(id: string): WebhookView | undefined {
    const entry = this.running.get(id);
    if (entry === undefined) return undefined;
    if (entry.record.status === "failed" && !this.closed) {
      const { lastError } = entry.record;
      entry.record.status = "active";
      delete entry.record.lastError;
      try {
        this.save();
      } catch (err) {
        entry.record.status = "failed";
        entry.record.lastError = lastError;
        throw err;
      }
      this.start(entry);
    }
    return view(entry.record);
  }

  /**
   * Gives the webhook a new secret, returned only here. POSTs go on being signed
   * with the old one for `graceSeconds`, so a receiver has time to accept both.
   */
  rotate(id: string, body: unknown = {}): (WebhookView & { secret: string }) | undefined {
    if (!isObject(body) || Array.isArray(body) || Object.keys(body).some((key) => key !== "graceSeconds")) {
      throw new StreamdError('The request body must be an object with only "graceSeconds"');
    }
    const grace = "graceSeconds" in body ? body.graceSeconds : DEFAULT_GRACE;
    if (!Number.isSafeInteger(grace) || (grace as number) < 0 || (grace as number) > MAX_GRACE) {
      throw new StreamdError(`"graceSeconds" must be an integer from 0 to ${MAX_GRACE}`);
    }
    const entry = this.running.get(id);
    if (entry === undefined) return undefined;
    if (this.closed) throw new StreamdNetworkError("The gateway is closing", 503);
    const record = settle(entry.record);
    const { secret: old, nextSecret, secretChangesAt } = record;
    const secret = hex(32);
    record.nextSecret = secret;
    record.secretChangesAt = new Date(Date.now() + (grace as number) * 1000).toISOString();
    settle(record);
    try {
      this.save();
    } catch (err) {
      record.secret = old;
      delete record.nextSecret;
      delete record.secretChangesAt;
      if (nextSecret !== undefined) Object.assign(record, { nextSecret, secretChangesAt });
      throw err;
    }
    return { ...view(record), secret };
  }

  /** Stops every webhook, abandoning in-flight posts, and saves each cursor. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const entry of this.running.values()) this.stop(entry);
    this.trySave();
  }

  private start(entry: Running): void {
    if (this.closed) return;
    const { record } = entry;
    const { client, retries = 5, timeout = 10_000, batchSize, pollInterval, retryDelay } = this.options;
    const controller = new AbortController();
    const sink = this.sink(record, timeout);
    let lastFailure = "delivery failed";
    const io = {
      signal: controller.signal,
      retryDelay,
      error: (text: string) => {
        lastFailure = text.replace(/^streamd: /, "");
        this.options.onError?.(lastFailure, record.id);
      },
    };
    const sub = client.onBatch(
      record.descriptor,
      async (events) => {
        const size = batchSize ?? events.length;
        let delivered = true;
        try {
          for (let i = 0; delivered && i < events.length; i += size) {
            const chunk = events.slice(i, i + size);
            delivered = await deliver(`[${chunk.map(serializeEvent).join(",")}]`, sink, retries, io);
            if (delivered) record.delivered += chunk.length;
          }
        } catch (err) {
          delivered = false;
          lastFailure = err instanceof Error ? message(err) : String(err);
        } finally {
          // Stopping before returning keeps the poller's cursor on this undelivered page.
          if (!delivered && !controller.signal.aborted) this.fail(entry, sub, lastFailure);
        }
        if (!delivered) return;
        // The poller moves its cursor past the page once this callback's promise settles, on a microtask.
        setTimeout(() => this.checkpoint(entry, sub), 0);
      },
      {
        ...(record.cursor === undefined ? { fromVersion: record.fromVersion } : { cursor: record.cursor }),
        ...(pollInterval !== undefined && { pollInterval }),
        ...(batchSize !== undefined && { batchSize }),
        // A start at the head saves its position once there, so a restart before any event does not skip ahead.
        onCaughtUp: () => this.checkpoint(entry, sub),
        onError: (err) => {
          this.options.onError?.(message(err), record.id);
          if (!sub.active) this.fail(entry, sub, message(err));
        },
      },
    );
    entry.sub = sub;
    entry.controller = controller;
  }

  /** Checked on every attempt, so a name re-pointed at a private address after registration is refused when next used. */
  private sink(record: WebhookRecord, timeout: number): DeliverySink {
    const target = parseTarget(record.url);
    return {
      send: async (body, signal) => {
        try {
          await checkTarget(target, { allowPrivate: this.options.allowPrivateTargets, lookup: this.options.lookup });
        } catch (err) {
          return { ok: false, failure: err instanceof Error ? err.message : String(err), retryable: true };
        }
        // Built per attempt, so a retry after the secret changes is signed with the new one.
        return webhookSink({ to: record.url, secret: settle(record).secret, timeout }).send(body, signal);
      },
    };
  }

  private current(entry: Running, sub: Subscription): boolean {
    return !this.closed && entry.sub === sub && this.running.get(entry.record.id) === entry;
  }

  private checkpoint(entry: Running, sub: Subscription): void {
    if (!this.current(entry, sub)) return;
    const cursor = sub.cursor;
    if (cursor === undefined || cursor === entry.record.cursor) return;
    entry.record.cursor = cursor;
    this.trySave(entry.record.id);
  }

  private fail(entry: Running, sub: Subscription, reason: string): void {
    if (!this.current(entry, sub) || entry.record.status === "failed") return;
    this.stop(entry);
    entry.record.status = "failed";
    entry.record.lastError = redactSecrets(reason);
    this.trySave(entry.record.id);
  }

  /** Stops the walk and records where it stopped; the cursor is safe to keep at any moment. */
  private stop(entry: Running): void {
    const { sub, controller } = entry;
    entry.sub = undefined;
    entry.controller = undefined;
    if (sub === undefined) return;
    sub.unsubscribe();
    if (sub.cursor !== undefined) entry.record.cursor = sub.cursor;
    controller?.abort();
  }

  private trySave(id?: string): void {
    try {
      this.save();
    } catch (err) {
      this.options.onError?.(`cannot write the webhook file: ${err instanceof Error ? err.message : String(err)}`, id);
    }
  }

  // As the CLI's cursor file: a rename replaces the file whole, so a crash mid-write never leaves a torn
  // file, and the fsync keeps a power loss from leaving the renamed file empty.
  private save(): void {
    const { file } = this.options;
    const temp = `${file}.${process.pid}.tmp`;
    const body = toJson({ webhooks: [...this.running.values()].map((entry) => entry.record) });
    // Exclusive create: a link planted at the predictable name fails the write instead of redirecting it.
    rmSync(temp, { force: true });
    const fd = openSync(temp, "wx", 0o600);
    try {
      writeSync(fd, `${body}\n`);
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    renameSync(temp, file);
  }
}
