import { StreamdError, eventId, normalizeAddress } from "@streamd/core";
import type { StreamdEvent, ViewRequest } from "@streamd/core";
import { fieldAt } from "./filter.js";

/** One `--arg`: read from each event, or a literal already in the node's JSON form. */
export type ViewArg = { from: "field"; path: string } | { from: "sender" } | { from: "literal"; value: string | number | boolean };

/** `--view` with its `--type-arg`s and `--arg`s, as plain data so options stay comparable and printable. */
export interface CliView {
  function: ViewRequest["function"];
  typeArguments: string[];
  args: ViewArg[];
}

export interface ViewFlags {
  view?: string;
  arg?: string[];
  "type-arg"?: string[];
}

export const VIEW_OPTIONS = {
  view: { type: "string" },
  arg: { type: "string", multiple: true },
  "type-arg": { type: "string", multiple: true },
} as const;

const FUNCTION = /^0x[0-9a-fA-F]{1,64}::[A-Za-z_]\w*::[A-Za-z_]\w*$/;
const UNSIGNED = /^u(8|16|32|64|128|256)$/;

function literal(raw: string, kind: string, text: string): string | number | boolean {
  const bits = UNSIGNED.exec(kind)?.[1];
  if (bits !== undefined) {
    if (!/^\d{1,78}$/.test(text) || BigInt(text) >= 1n << BigInt(bits)) throw new Error(`--arg ${raw}: not a ${kind}`);
    // The node takes integers to 32 bits as JSON numbers and wider ones as strings.
    return Number(bits) <= 32 ? Number(text) : BigInt(text).toString();
  }
  switch (kind) {
    case "address": {
      const address = normalizeAddress(text);
      if (address === undefined) throw new Error(`--arg ${raw}: not an address`);
      return address;
    }
    case "bool":
      if (text !== "true" && text !== "false") throw new Error(`--arg ${raw}: not true or false`);
      return text === "true";
    case "string":
      return text;
    case "hex":
      if (!/^0x([0-9a-fA-F]{2})*$/.test(text)) throw new Error(`--arg ${raw}: not 0x and whole bytes of hex`);
      return text;
    default:
      throw new Error(`--arg must be field:<path>, sender, or <type>:<value> with type address, bool, u8 to u256, string or hex: ${raw}`);
  }
}

function argument(raw: string): ViewArg {
  if (raw === "sender") return { from: "sender" };
  const colon = raw.indexOf(":");
  const [kind, text] = colon === -1 ? ["", ""] : [raw.slice(0, colon), raw.slice(colon + 1)];
  if (kind !== "field") return { from: "literal", value: literal(raw, kind, text) };
  if (text.split(".").includes("")) throw new Error(`--arg ${raw}: not a dotted path into the event's data`);
  return { from: "field", path: text };
}

/** The view the flags describe, or undefined when none is set; throws a message naming the flag. */
export function parseView(flags: ViewFlags): CliView | undefined {
  const { view, arg = [], "type-arg": typeArguments = [] } = flags;
  if (view === undefined) {
    if (arg.length + typeArguments.length > 0) throw new Error(`--${arg.length > 0 ? "arg" : "type-arg"} needs --view`);
    return undefined;
  }
  if (!FUNCTION.test(view)) throw new Error(`--view must be <address>::<module>::<function>: ${view}`);
  if (typeArguments.some((type) => type.trim() === "")) throw new Error("--type-arg must not be empty");
  return { function: view as CliView["function"], typeArguments, args: arg.map(argument) };
}

/** The `withState` builder for `view`; throws for an event without the field or sender an argument names. */
export function viewRequest(view: CliView): (event: StreamdEvent) => ViewRequest {
  return (event) => ({
    function: view.function,
    typeArguments: view.typeArguments,
    functionArguments: view.args.map((arg) => {
      if (arg.from === "literal") return arg.value;
      const value = arg.from === "sender" ? event.sender : fieldAt(event.data, arg.path.split("."));
      if (value === undefined) {
        const what = arg.from === "sender" ? "sender" : `data field "${arg.path}"`;
        throw new StreamdError(`--view ${view.function}: event ${eventId(event)} has no ${what}`);
      }
      return value;
    }),
  });
}
