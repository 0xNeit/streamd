import { StreamdError, isObject } from "@streamd/core";
import { GATEWAY_SCOPES } from "@streamd/gateway";
import type { GatewayScope, GatewayToken } from "@streamd/gateway";

/** Reads a `--token-file`. Errors name an entry by position and field, never its token. */
export function parseTokens(text: string): GatewayToken[] {
  let body: unknown;
  try {
    body = JSON.parse(text);
  } catch {
    // JSON.parse quotes the text around the mistake, which could be a token.
    throw new StreamdError("not JSON");
  }
  if (!isObject(body) || !Array.isArray(body.tokens) || body.tokens.length === 0) {
    throw new StreamdError('expected { "tokens": [{ "name", "token", "scopes" }] }');
  }
  const names = new Set<string>();
  return body.tokens.map((entry: unknown, i) => {
    const bad = (field: string, expected: string) => new StreamdError(`tokens[${i}]: "${field}" must be ${expected}`);
    if (!isObject(entry)) throw new StreamdError(`tokens[${i}] must be an object`);
    const { name, token, scopes, ...rest } = entry;
    if (Object.keys(rest).length > 0) throw new StreamdError(`tokens[${i}] takes only "name", "token" and "scopes"`);
    if (typeof name !== "string" || name === "" || names.has(name)) throw bad("name", "a non-empty string of its own");
    names.add(name);
    // A header drops or refuses anything else, so such a token could never match.
    if (typeof token !== "string" || !/^[\x21-\x7e]{16,}$/.test(token)) throw bad("token", "at least 16 printable ASCII characters with no spaces");
    if (!Array.isArray(scopes) || scopes.length === 0 || scopes.some((s) => !GATEWAY_SCOPES.includes(s as GatewayScope))) {
      throw bad("scopes", `a non-empty list from ${GATEWAY_SCOPES.join(", ")}`);
    }
    return { name, token, scopes: scopes as GatewayScope[] };
  });
}
