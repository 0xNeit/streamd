import { createHash, timingSafeEqual } from "node:crypto";
import type { Server, WebSocketHandler } from "bun";
import { DEFAULT_LIMIT, RequestLimiter, SharedFetches, StreamdError, StreamdNetworkError, isObject, pageJson, redactSecrets } from "@streamd/core";
import type { EventAdapter, EventDescriptor, FetchOptions, PrometheusSource, StreamdClient } from "@streamd/core";
import { TopicHistory } from "./history.js";
import type { HistoryOptions } from "./history.js";
import { METRICS_CONTENT_TYPE, renderMetrics } from "./metrics.js";
import { Topics } from "./topics.js";
import type { Entry, Subscriber, Topic, TopicStatus } from "./topics.js";
import { Webhooks } from "./webhooks.js";
import type { WebhooksOptions } from "./webhooks.js";
import { parseDescriptor, parseFetchOptions, toJson, toWireError } from "./wire.js";

/** What a scoped token opens: the live streams, `GatewayAdapter`'s reads, or the webhook API. */
export const GATEWAY_SCOPES = ["streams", "fetch", "webhooks"] as const;
export type GatewayScope = (typeof GATEWAY_SCOPES)[number];

export interface GatewayToken {
  /** Names the token in errors, which never show it. */
  name: string;
  token: string;
  scopes: readonly GatewayScope[];
}

export interface GatewayOptions {
  /** Every topic polls through this client, so its limits and defaults apply. */
  client: StreamdClient;
  /**
   * The source of `GatewayAdapter` reads that no topic serves (a start, an
   * end, an offset, newest first), shared across identical requests within
   * `pollInterval`. Without it those reads are refused. Its calls go through
   * a limiter of the gateway's own, not `client`'s.
   */
  adapter?: EventAdapter;
  /** Upstream reads in flight at once; past it they wait (default: 4). */
  maxUpstreamRequests?: number;
  /** After this many ms an upstream read fails with a `StreamdNetworkError` (default: 30000). */
  requestTimeout?: number;
  /**
   * Opens every route, carried as `Authorization: Bearer` or `access_token`.
   * With neither it nor `tokens`, only requests whose `Host` is loopback are served.
   */
  token?: string;
  /** Tokens that open only the routes in their scopes; `/v1/status` and `/metrics` stay `token`'s. */
  tokens?: readonly GatewayToken[];
  /** Browser origins answered with CORS headers and let open WebSockets; `"*"` for any. */
  allowOrigins?: readonly string[];
  /** Distinct descriptors followed at once (default: 32). */
  maxTopics?: number;
  /** Open streams, SSE and WebSocket together (default: 1000). */
  maxConnections?: number;
  /** Events each topic keeps for resuming (default: 1000). */
  buffer?: number;
  /** How long, in ms, a topic outlives its last client (default: 60000). */
  linger?: number;
  /** Unsent bytes past which a live stream is closed, to be resumed by its client; one catching up waits instead, so give the server an idle timeout (default: 1 MiB). */
  maxQueuedBytes?: number;
  /** Interval, in ms, of the SSE keepalive comment (default: 15000). */
  keepAlive?: number;
  pollInterval?: number;
  batchSize?: number;
  /**
   * Keeps each topic's events and position in SQLite, so clients resume past
   * `buffer` and across a restart. The database is the caller's to close, after
   * the gateway, and serves one gateway at a time.
   */
  history?: HistoryOptions;
  /**
   * Enables `/v1/webhooks`: registered webhooks kept in `webhooks.file`, each
   * polled through `client` (at `pollInterval` unless it sets its own),
   * each starting at the head `adapter` reports at registration.
   */
  webhooks?: Omit<WebhooksOptions, "client" | "headVersion">;
  /**
   * Adapter snapshots `GET /metrics` renders under `streamd_gateway_adapter`.
   * The caller builds the adapters `client` and `adapter` read through, so it
   * wraps them in `adapterMetrics` and labels each source.
   */
  metrics?: () => readonly PrometheusSource[];
  /** A topic's polling errors; the topic keeps polling unless its poller gave up. */
  onError?: (error: Error, descriptor: EventDescriptor) => void;
}

export interface GatewayStatus {
  topics: TopicStatus[];
  connections: number;
  /** Registered webhooks, active or failed. */
  webhooks: number;
}

/** What a WebSocket carries from its upgrade to its `open`. */
export interface SocketData {
  topic: Topic;
  /** The id to resume after, read again at `open` so nothing published in between is missed. */
  after: string;
  close?: () => void;
  /** Sends more of the backlog, once what was sent has drained. */
  drain?: () => void;
}

export interface Gateway {
  /**
   * The HTTP handler, for `Bun.serve`'s `fetch` or any `Request -> Response`
   * host. WebSockets need `server`, from `Bun.serve`, and resolve `undefined`
   * once upgraded.
   */
  fetch(request: Request, server?: Server<SocketData>): Promise<Response | undefined>;
  /** `Bun.serve`'s `websocket` handler for `/v1/ws`. */
  websocket: WebSocketHandler<SocketData>;
  status(): GatewayStatus;
  /** What `GET /metrics` answers: Prometheus text exposition format. */
  metrics(): string;
  /** Stops every topic and closes every stream. */
  close(): void;
}

interface Connection {
  transport: "sse" | "websocket";
  close(): void;
}

const MAX_DESCRIPTOR = 16 * 1024;
const MAX_BODY = 64 * 1024;
const LOOPBACK_HOST = /^(?:localhost|127(?:\.\d{1,3}){3}|\[::1\])(?::\d+)?$/i;
const encoder = new TextEncoder();

function digest(text: string): Buffer {
  return createHash("sha256").update(text).digest();
}

function sseEntry(topic: Topic, entry: Entry): string {
  return `id: ${topic.id(entry.seq)}\ndata: ${entry.line}\n\n`;
}

function json(body: unknown, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(toJson(body), { status, headers: { "content-type": "application/json", ...headers } });
}

/** The response for `err`: 400 for bad input, a network error's own status, else 502 or 500. */
function errorResponse(err: unknown): Response {
  const body = { error: toWireError(err, redactSecrets) };
  if (err instanceof StreamdNetworkError) {
    const code = err.statusCode;
    const status = code !== undefined && code >= 400 && code <= 599 ? code : 502;
    const headers: Record<string, string> = {};
    if (err.retryAfter !== undefined) headers["retry-after"] = String(Math.ceil(err.retryAfter / 1000));
    return json(body, status, headers);
  }
  return json(body, err instanceof StreamdError ? 400 : 500);
}

/** The descriptor a stream request names in its `descriptor` query parameter, as JSON. */
function descriptorParam(url: URL): EventDescriptor {
  const raw = url.searchParams.get("descriptor");
  if (raw === null) throw new StreamdError('"descriptor" query parameter is required');
  if (raw.length > MAX_DESCRIPTOR) throw new StreamdError('"descriptor" is too long');
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    throw new StreamdError('"descriptor" must be JSON');
  }
  return parseDescriptor(value);
}

/** The body as text, read no further than `MAX_BODY` bytes, whatever `content-length` claims. */
async function boundedText(request: Request): Promise<string> {
  const tooLarge = () => new StreamdNetworkError(`Request bodies are limited to ${MAX_BODY} bytes`, 413);
  if (Number(request.headers.get("content-length") ?? 0) > MAX_BODY) throw tooLarge();
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const chunk of request.body ?? []) {
    size += chunk.byteLength;
    if (size > MAX_BODY) throw tooLarge();
    chunks.push(chunk);
  }
  return new TextDecoder().decode(Buffer.concat(chunks));
}

async function readJson(request: Request): Promise<unknown> {
  // Anything else is a form a page on another origin could post without a preflight.
  if (!request.headers.get("content-type")?.startsWith("application/json")) {
    throw new StreamdNetworkError("Requests must be sent as application/json", 415);
  }
  const text = await boundedText(request);
  try {
    return JSON.parse(text);
  } catch {
    throw new StreamdError("The request body must be JSON");
  }
}

async function readBody(request: Request): Promise<{ descriptor: EventDescriptor; options: FetchOptions; durable: boolean }> {
  const body = await readJson(request);
  if (!isObject(body)) throw new StreamdError("The request body must be an object");
  const { durable = false } = body;
  if (typeof durable !== "boolean") throw new StreamdError('"durable" must be a boolean');
  return { descriptor: parseDescriptor(body.descriptor), options: parseFetchOptions(body.options), durable };
}

const WEBHOOK_PATH = /^\/v1\/webhooks\/([0-9a-f]{16})(?:\/(resume|rotate))?$/;

function notFound(): Response {
  return json({ error: { name: "Error", message: "Not found" } }, 404);
}

/** A request the topic serves: no start, end, offset or newest-first order. */
function live(options: FetchOptions): boolean {
  const { cursor, fromVersion, toVersion, offset, orderBy } = options;
  return cursor === undefined && fromVersion === undefined && toVersion === undefined && offset === undefined && orderBy !== "desc";
}

/** Entries read at a time for a stream that is catching up. */
const BACKLOG_PAGE = 100;

/**
 * What a stream still catching up is owed when its topic ends for good, at most
 * the memory ring. With a history the topic reopens, and its client resumes.
 */
function unsent(topic: Topic, sent: number): readonly Entry[] {
  return topic.kept || sent >= topic.seq ? [] : (topic.read(sent, topic.seq - sent) ?? []);
}

/** The topic and where a stream starts in it: its newest event, or `lastEventId`, which must still be held. */
function resume(topics: Topics, descriptor: EventDescriptor, lastEventId: string | null) {
  const topic = topics.open(descriptor);
  if (lastEventId === null || lastEventId === "") return { topic, start: topic.seq };
  const start = topic.position(lastEventId);
  if (start === undefined) {
    topics.touch(topic);
    throw new StreamdNetworkError(`Event ${lastEventId} is no longer held; start the stream again`, 410);
  }
  return { topic, start };
}

/** A token's digest and what it opens. */
interface Grant {
  digest: Buffer;
  scopes: ReadonlySet<GatewayScope> | "all";
}

function grantsOf({ token, tokens }: GatewayOptions): Grant[] {
  // No grants would mean no token is asked for, which an empty list cannot have meant.
  if (tokens?.length === 0) throw new StreamdError("tokens must not be empty; leave it out for a gateway without them");
  if (token === "") throw new StreamdError("token must not be empty; leave it out for a gateway without one");
  const grants: Grant[] = token === undefined ? [] : [{ digest: digest(token), scopes: "all" }];
  for (const { name, token: scoped, scopes } of tokens ?? []) {
    if (typeof scoped !== "string" || scoped === "") throw new StreamdError(`token ${JSON.stringify(name)} must not be empty`);
    if (scopes.length === 0 || scopes.some((scope) => !GATEWAY_SCOPES.includes(scope))) {
      throw new StreamdError(`token ${JSON.stringify(name)} needs scopes from ${GATEWAY_SCOPES.join(", ")}`);
    }
    const hashed = digest(scoped);
    if (grants.some((grant) => grant.digest.equals(hashed))) throw new StreamdError(`token ${JSON.stringify(name)} is given twice`);
    grants.push({ digest: hashed, scopes: new Set(scopes) });
  }
  return grants;
}

/** The scope a path needs, or `undefined` for one only the full token opens. */
function scopeOf(path: string): GatewayScope | undefined {
  if (path === "/v1/events" || path === "/v1/ws") return "streams";
  if (path === "/v1/fetch" || path === "/v1/head" || path === "/v1/earliest") return "fetch";
  return path === "/v1/webhooks" || path.startsWith("/v1/webhooks/") ? "webhooks" : undefined;
}

/**
 * A gateway over `options.client`: one topic per descriptor however many
 * clients follow it, served as Server-Sent Events and WebSocket streams.
 */
export function createGateway(options: GatewayOptions): Gateway {
  // Checked before anything starts, since a caller refused here has no gateway to close.
  const grants = grantsOf(options);
  for (const name of ["maxTopics", "maxConnections", "buffer", "maxUpstreamRequests", "requestTimeout"] as const) {
    const value = options[name];
    if (value !== undefined && !(Number.isSafeInteger(value) && value > 0)) {
      throw new StreamdError(`${name} must be a positive integer: ${value}`);
    }
  }
  const topics = new Topics({
    client: options.client,
    maxTopics: options.maxTopics ?? 32,
    buffer: options.buffer ?? 1000,
    linger: options.linger ?? 60_000,
    pollInterval: options.pollInterval,
    batchSize: options.batchSize,
    onError: options.onError,
    ...(options.history !== undefined && { history: new TopicHistory(options.history) }),
  });
  const requestTimeout = options.requestTimeout ?? 30_000;
  const limited = options.adapter === undefined
    ? undefined
    : new RequestLimiter(options.maxUpstreamRequests ?? 4, Infinity, requestTimeout).wrap(options.adapter);
  const upstream = limited === undefined
    ? undefined
    : new SharedFetches(limited, requestTimeout).view(options.pollInterval ?? 1000);
  const headVersion = limited?.getHeadVersion;
  if (options.webhooks !== undefined && headVersion === undefined) {
    throw new StreamdError("webhooks need an adapter with getHeadVersion, to fix each webhook's start");
  }
  const webhooks = options.webhooks === undefined
    ? undefined
    : new Webhooks({ pollInterval: options.pollInterval, ...options.webhooks, client: options.client, headVersion: headVersion! });
  const maxConnections = options.maxConnections ?? 1000;
  const maxQueuedBytes = options.maxQueuedBytes ?? 1024 * 1024;
  const allowed = new Set(options.allowOrigins ?? []);
  const connections = new Set<Connection>();
  /** WebSockets upgraded and not yet open, counted against `maxConnections` too. */
  let upgrading = 0;
  const keepAlive = new Set<() => void>();
  const ticker = setInterval(() => keepAlive.forEach((ping) => ping()), options.keepAlive ?? 15_000);
  ticker.unref?.();

  function corsHeaders(request: Request): Record<string, string> {
    const origin = request.headers.get("origin");
    if (origin === null) return {};
    if (allowed.has("*")) return { "access-control-allow-origin": "*" };
    return allowed.has(origin) ? { "access-control-allow-origin": origin, vary: "Origin" } : {};
  }

  /** `undefined` when the request may go on, else the status refusing it. */
  function refusal(request: Request, url: URL): 401 | 403 | undefined {
    // With no token the gateway trusts loopback, so a page that rebinds its own name to 127.0.0.1 is refused.
    if (grants.length === 0) return LOOPBACK_HOST.test(request.headers.get("host") ?? url.host) ? undefined : 401;
    const header = request.headers.get("authorization");
    const given = header?.startsWith("Bearer ") ? header.slice(7) : url.searchParams.get("access_token");
    if (given === null || given === undefined) return 401;
    const hashed = digest(given);
    let scopes: Grant["scopes"] | undefined;
    // Every grant is compared, so timing does not say which matched.
    for (const grant of grants) if (timingSafeEqual(hashed, grant.digest)) scopes = grant.scopes;
    if (scopes === undefined) return 401;
    const needed = scopeOf(url.pathname);
    return scopes === "all" || (needed !== undefined && scopes.has(needed)) ? undefined : 403;
  }

  function reserve(): void {
    if (connections.size + upgrading >= maxConnections) {
      throw new StreamdNetworkError(`The gateway holds at most ${maxConnections} streams`, 503);
    }
  }

  function events(request: Request, url: URL): Response {
    reserve();
    const descriptor = descriptorParam(url);
    const lastEventId = request.headers.get("last-event-id") ?? url.searchParams.get("lastEventId");
    const { topic, start } = resume(topics, descriptor, lastEventId);
    /** The last entry written; while it trails the topic the stream is read from the topic at its client's pace. */
    let sent = start;
    let controller!: ReadableStreamDefaultController<Uint8Array>;
    let open = true;
    const close = (reason?: Error) => {
      if (!open) return;
      open = false;
      topics.leave(topic, subscriber);
      connections.delete(connection);
      keepAlive.delete(ping);
      try {
        // Erroring discards what is queued, so a dropped client holds no memory once out of the count.
        if (reason === undefined) controller.close();
        else controller.error(reason);
      } catch {
        // Already closed by the client going away.
      }
    };
    const write = (text: string) => {
      if (open) controller.enqueue(encoder.encode(text));
    };
    const writeEntries = (entries: readonly Entry[]) => {
      // Moved first: enqueueing can call pull at once, which would read these again.
      sent = entries.at(-1)!.seq;
      write(entries.map((entry) => sseEntry(topic, entry)).join(""));
    };
    const catchUp = () => {
      if (!open || sent >= topic.seq) return;
      try {
        const entries = topic.read(sent, BACKLOG_PAGE);
        if (entries === undefined) close(new Error("The rest is no longer held"));
        else writeEntries(entries);
      } catch {
        close(new Error("The rest could not be read; resume from the last id"));
      }
    };
    const dropIfSlow = () => {
      // A client this far behind is dropped rather than buffered without bound; it resumes from the topic.
      if (open && (controller.desiredSize ?? 0) < 0) close(new Error("Too slow; resume from the last id"));
    };
    const subscriber: Subscriber = {
      deliver: (entries) => {
        // One still catching up reads these from the topic when it gets there.
        if (sent !== entries[0]!.seq - 1) return;
        writeEntries(entries);
        dropIfSlow();
      },
      end: (message) => {
        const rest = unsent(topic, sent);
        if (rest.length > 0) writeEntries(rest);
        write(`event: end\ndata: ${JSON.stringify({ message })}\n\n`);
        close();
      },
    };
    const connection: Connection = { transport: "sse", close: () => close() };
    const ping = () => {
      // A stream catching up has data queued already.
      if (sent < topic.seq) return;
      write(": keepalive\n\n");
      dropIfSlow();
    };
    const body = new ReadableStream<Uint8Array>(
      {
        start(c) {
          controller = c;
          // An id with no data sets EventSource's last id, so a client that saw no event still resumes.
          write(`id: ${topic.id(start)}\n\n`);
        },
        pull: catchUp,
        cancel: () => close(),
      },
      new ByteLengthQueuingStrategy({ highWaterMark: maxQueuedBytes }),
    );
    connections.add(connection);
    keepAlive.add(ping);
    topics.join(topic, subscriber);
    request.signal.addEventListener("abort", () => close(), { once: true });
    return new Response(body, {
      headers: {
        "content-type": "text/event-stream",
        "cache-control": "no-cache",
        "x-accel-buffering": "no",
      },
    });
  }

  /** A browser sends `Origin` on every WebSocket and no CORS check applies, so it is checked here. */
  function originAllowed(request: Request): boolean {
    const origin = request.headers.get("origin");
    if (origin === null || allowed.has("*") || allowed.has(origin)) return true;
    try {
      return new URL(origin).host === request.headers.get("host");
    } catch {
      return false;
    }
  }

  function upgrade(request: Request, url: URL, server: Server<SocketData> | undefined): Response | undefined {
    if (!originAllowed(request)) return json({ error: { name: "StreamdError", message: "Origin not allowed" } }, 403);
    if (server === undefined) return json({ error: { name: "Error", message: "WebSockets need Bun.serve" } }, 501);
    reserve();
    const { topic, start } = resume(topics, descriptorParam(url), url.searchParams.get("lastEventId"));
    const after = topic.id(start);
    upgrading++;
    if (server.upgrade(request, { data: { topic, after } })) return undefined;
    upgrading--;
    return json({ error: { name: "StreamdError", message: "Expected a WebSocket upgrade" } }, 400);
  }

  const websocket: WebSocketHandler<SocketData> = {
    open(ws) {
      upgrading--;
      const { topic } = ws.data;
      const start = topic.position(ws.data.after);
      if (topics.get(topic.descriptor) !== topic || start === undefined) {
        ws.close(4410, "Resume point no longer held; start the stream again");
        return;
      }
      let sent = start;
      // A send Bun dropped (0) past its own backpressure limit would leave a gap, so the socket closes.
      const send = (entry: Entry): boolean => {
        if (ws.send(`{"id":"${topic.id(entry.seq)}","event":${entry.line}}`) === 0) {
          ws.close(1013, "Too slow; resume from the last id");
          return false;
        }
        sent = entry.seq;
        return true;
      };
      const catchUp = () => {
        while (ws.readyState === 1 && sent < topic.seq) {
          let entries: Entry[] | undefined;
          try {
            entries = topic.read(sent, BACKLOG_PAGE);
          } catch {
            return void ws.close(1011, "The rest could not be read; resume from the last id");
          }
          if (entries === undefined) return void ws.close(4410, "The rest is no longer held");
          for (const entry of entries) {
            // Whatever is queued now brings a drain, which carries on from here.
            if (ws.getBufferedAmount() > maxQueuedBytes / 2 || !send(entry)) return;
          }
        }
      };
      ws.data.drain = catchUp;
      const subscriber: Subscriber = {
        deliver: (entries) => {
          // One still catching up reads these from the topic when it gets there.
          if (sent !== entries[0]!.seq - 1) return;
          for (const entry of entries) if (!send(entry)) return;
          // As for SSE: a client this far behind is dropped, to resume from the topic.
          if (ws.getBufferedAmount() > maxQueuedBytes) ws.close(1013, "Too slow; resume from the last id");
        },
        end: (message) => {
          for (const entry of unsent(topic, sent)) if (!send(entry)) return;
          ws.send(JSON.stringify({ end: message }));
          ws.close(1011, "Topic ended");
        },
      };
      const connection: Connection = { transport: "websocket", close: () => ws.close(1001, "Gateway closing") };
      ws.data.close = () => {
        topics.leave(topic, subscriber);
        connections.delete(connection);
      };
      connections.add(connection);
      topics.join(topic, subscriber);
      ws.send(JSON.stringify({ id: ws.data.after }));
      catchUp();
    },
    message() {},
    drain(ws) {
      ws.data.drain?.();
    },
    close(ws) {
      ws.data.close?.();
    },
  };

  /**
   * A page for `GatewayAdapter`. Topic pages carry `t:<id>` cursors and
   * upstream pages `u:<cursor>`, so each walk stays on the source it began on.
   * A `durable` walk never begins on a topic, whose cursors end with it.
   */
  async function fetchPage(descriptor: EventDescriptor, options: FetchOptions, durable: boolean): Promise<Response> {
    const { cursor } = options;
    if (live(options) && !durable) {
      const topic = topics.open(descriptor);
      topics.touch(topic);
      return json({ events: [], nextCursor: `t:${topic.id(topic.seq)}`, hasMore: false });
    }
    if (cursor?.startsWith("t:")) {
      const topic = topics.reopen(descriptor);
      const start = topic?.position(cursor.slice(2));
      const page = start === undefined ? undefined : topic!.read(start, options.limit ?? DEFAULT_LIMIT);
      if (topic === undefined || page === undefined) {
        throw new StreamdNetworkError("This topic cursor is no longer held; start the walk again", 410);
      }
      topics.touch(topic);
      const failure = page.length === 0 ? topics.failure(topic) : undefined;
      if (failure !== undefined) throw new StreamdNetworkError(`This topic stopped and is being tried again: ${failure}`, 503);
      const next = page.length === 0 ? cursor : `t:${topic.id(page.at(-1)!.seq)}`;
      const body = `{"events":[${page.map((e) => e.line).join(",")}],"nextCursor":${JSON.stringify(next)},"hasMore":${(page.at(-1)?.seq ?? topic.seq) < topic.seq}}`;
      return new Response(body, { headers: { "content-type": "application/json" } });
    }
    if (cursor !== undefined && !cursor.startsWith("u:")) throw new StreamdError("Not a gateway cursor");
    if (upstream === undefined) throw new StreamdError("This gateway serves live topics only");
    // The page may be shared with other callers, so it is copied, never prefixed in place.
    const page = await upstream.fetchEvents(descriptor, { ...options, cursor: cursor?.slice(2) });
    return json(pageJson({ ...page, nextCursor: page.nextCursor === undefined ? undefined : `u:${page.nextCursor}` }));
  }

  async function version(request: Request, method: "getHeadVersion" | "getEarliestVersion"): Promise<Response> {
    const { descriptor } = await readBody(request);
    const read = limited?.[method];
    if (read === undefined) throw new StreamdError(`This gateway's source has no ${method}`);
    return json({ version: await read(descriptor) });
  }

  function route(request: Request, url: URL, server?: Server<SocketData>): Response | undefined | Promise<Response> {
    if (url.pathname === "/v1/events" && request.method === "GET") return events(request, url);
    if (url.pathname === "/v1/ws" && request.method === "GET") return upgrade(request, url, server);
    if (url.pathname === "/v1/status" && request.method === "GET") return json(status());
    if (url.pathname === "/metrics" && request.method === "GET") {
      return new Response(metrics(), { headers: { "content-type": METRICS_CONTENT_TYPE } });
    }
    if (webhooks !== undefined && url.pathname.startsWith("/v1/webhooks")) return webhookRoute(webhooks, request, url);
    if (request.method === "POST") {
      if (url.pathname === "/v1/fetch") return readBody(request).then(({ descriptor, options, durable }) => fetchPage(descriptor, options, durable));
      if (url.pathname === "/v1/head") return version(request, "getHeadVersion");
      if (url.pathname === "/v1/earliest") return version(request, "getEarliestVersion");
    }
    return notFound();
  }

  async function webhookRoute(hooks: Webhooks, request: Request, url: URL): Promise<Response> {
    // Without a token, any page the operator visits can reach a loopback gateway, so browsers are kept off it.
    if (grants.length === 0 && request.headers.get("origin") !== null) {
      return json({ error: { name: "StreamdError", message: "Webhooks are not served to browsers without a token" } }, 403);
    }
    if (url.pathname === "/v1/webhooks") {
      if (request.method === "GET") return json({ webhooks: hooks.list() });
      if (request.method === "POST") return json(await hooks.create(await readJson(request)), 201);
      return notFound();
    }
    const match = WEBHOOK_PATH.exec(url.pathname);
    const id = match?.[1];
    if (id === undefined) return notFound();
    if (match![2] !== undefined) {
      if (request.method !== "POST") return notFound();
      // The body is optional on rotate, but one that is there is read or refused, never ignored: it may shorten the grace period.
      const bare = request.body === null || request.headers.get("content-length") === "0";
      const changed = match![2] === "resume" ? hooks.resume(id) : hooks.rotate(id, bare ? {} : await readJson(request));
      return changed === undefined ? notFound() : json(changed);
    }
    if (request.method === "GET") {
      const found = hooks.get(id);
      return found === undefined ? notFound() : json(found);
    }
    if (request.method === "DELETE") return hooks.delete(id) ? new Response(null, { status: 204 }) : notFound();
    return notFound();
  }

  function status(): GatewayStatus {
    return { topics: topics.status(), connections: connections.size, webhooks: webhooks?.size ?? 0 };
  }

  function metrics(): string {
    const held = topics.status();
    const streams = { sse: 0, websocket: 0 };
    for (const connection of connections) streams[connection.transport]++;
    const hooks = { active: 0, failed: 0 };
    for (const hook of webhooks?.list() ?? []) hooks[hook.status]++;
    const buffered = held.reduce((sum, topic) => sum + topic.buffered, 0);
    return renderMetrics({ topics: held.length, streams, webhooks: hooks, buffered }, options.metrics?.() ?? []);
  }

  return {
    async fetch(request, server) {
      const cors = corsHeaders(request);
      if (request.method === "OPTIONS") {
        return new Response(null, {
          status: 204,
          headers: {
            ...cors,
            "access-control-allow-methods": "GET, POST, DELETE, OPTIONS",
            "access-control-allow-headers": "authorization, content-type, last-event-id",
            "access-control-max-age": "600",
          },
        });
      }
      const url = new URL(request.url);
      let response: Response | undefined;
      const refused = refusal(request, url);
      if (refused === 403) {
        response = json({ error: { name: "StreamdError", message: "This token does not open this route" } }, 403);
      } else if (refused === 401) {
        response = json({ error: { name: "StreamdError", message: "Unauthorized" } }, 401, { "www-authenticate": "Bearer" });
      } else {
        try {
          response = await route(request, url, server);
        } catch (err) {
          response = errorResponse(err);
        }
      }
      for (const [name, value] of Object.entries(cors)) response?.headers.set(name, value);
      return response;
    },
    websocket,
    status,
    metrics,
    close() {
      clearInterval(ticker);
      webhooks?.close();
      for (const connection of [...connections]) connection.close();
      topics.close();
    },
  };
}
