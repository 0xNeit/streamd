import type { IncomingMessage, ServerResponse } from "node:http";

/** The request's body as a web stream that pauses the socket when not read, and never destroys it. */
function bodyOf(req: IncomingMessage): ReadableStream<Uint8Array> {
  let open = true;
  const settle = (act: () => void) => {
    if (!open) return;
    open = false;
    act();
  };
  return new ReadableStream<Uint8Array>({
    start(controller) {
      req.on("data", (chunk: Buffer) => {
        if (!open) return;
        controller.enqueue(new Uint8Array(chunk));
        if ((controller.desiredSize ?? 0) <= 0) req.pause();
      });
      req.on("end", () => settle(() => controller.close()));
      req.on("error", (err) => settle(() => controller.error(err)));
      req.on("close", () => settle(() => controller.error(new Error("the client closed the connection"))));
    },
    pull() {
      req.resume();
    },
    // Destroying the request here would close the socket before the refusal is written.
    cancel() {
      open = false;
      req.pause();
    },
  });
}

function toRequest(req: IncomingMessage, body: Uint8Array | undefined): Request {
  const headers = new Headers();
  for (let i = 0; i < req.rawHeaders.length; i += 2) headers.append(req.rawHeaders[i]!, req.rawHeaders[i + 1]!);
  const method = req.method ?? "GET";
  // The Host header is the client's to choose, so the origin is a fixed one.
  const url = new URL(req.url ?? "/", "http://localhost").href;
  if (method === "GET" || method === "HEAD") return new Request(url, { method, headers });
  const init = { method, headers, body: body ?? bodyOf(req), duplex: "half" };
  return new Request(url, init as RequestInit);
}

function send(req: IncomingMessage, res: ServerResponse, status: number, headers: Headers, body: Uint8Array | string): void {
  if (res.headersSent || res.destroyed) return;
  headers.forEach((value, name) => res.setHeader(name, value));
  // Otherwise Node reads the rest of a refused body, however long, to reuse the connection.
  if (!req.complete) res.setHeader("connection", "close");
  res.writeHead(status).end(body);
}

const TEXT = () => new Headers({ "content-type": "text/plain; charset=utf-8" });

/**
 * Runs a `createReceiver` or `createAlertReceiver` handler under `node:http`
 * or as an Express route. The body is streamed, so the receiver's
 * `maxBodyBytes` stops an oversized one while it arrives.
 *
 * The signature covers the raw bytes, so mount it before any body parser. A
 * body kept raw by `express.raw()` is used; one already parsed answers 500.
 */
export function toNodeHandler(
  receiver: (request: Request) => Promise<Response>,
): (req: IncomingMessage, res: ServerResponse) => Promise<void> {
  return async (req, res) => {
    const parsed = (req as { body?: unknown }).body;
    const raw = parsed instanceof Uint8Array ? parsed : undefined;
    if (raw === undefined && req.readableDidRead) {
      return send(req, res, 500, TEXT(), "the body was already read: mount this handler before any body parser");
    }
    let request: Request;
    try {
      request = toRequest(req, raw);
    } catch {
      return send(req, res, 400, TEXT(), "malformed request");
    }
    try {
      const response = await receiver(request);
      const body = new Uint8Array(await response.arrayBuffer());
      send(req, res, response.status, response.headers, body);
    } catch {
      // A client that went away has no one to answer; anything else is retryable.
      send(req, res, 500, TEXT(), "delivery failed");
    }
  };
}
