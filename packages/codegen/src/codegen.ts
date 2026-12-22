import { normalizeAddress, StreamdError } from "@streamd/core";
import type { EventColumnType } from "@streamd/core";
import type { FieldAbi, ModuleAbi, MoveType, StructAbi, ViewAbi } from "./abi.js";
import { arbitraryWriter, BYTE_LENGTH } from "./arbitraries.js";
import type { ArbitraryContext } from "./arbitraries.js";
import { ADDRESS_SCHEMA } from "./schema.js";
import type { JsonSchema, SchemaContext } from "./schema.js";

/** One module, or every module at `address` when `module` is unset. */
export interface ModuleRef {
  address: string;
  module?: string;
}

/** Reads one module's ABI; called at most once per module. */
export type LoadModule = (address: string, module: string) => Promise<ModuleAbi>;

/** Reads every module's ABI at an account. */
export type ListModules = (address: string) => Promise<ModuleAbi[]>;

export interface GenerateOptions {
  /** Expands targets that name no module. */
  list?: ListModules;
  /** Writes a `handle` descriptor builder per `EventHandle` field of a resource; default true. */
  handles?: boolean;
  /** Writes an `is<Type>` runtime check per generated type; default false. */
  validators?: boolean;
  /** Writes an `arbitrary<Type>` random payload generator per generated type; default false. */
  arbitraries?: boolean;
  /** Writes a table spec per event type and its DDL; default none. */
  tables?: TableWriter;
  /** How the chain's node writes values as JSON; default Aptos's. */
  dialect?: Dialect;
}

/** Where a value of one Move type is stored, relative to the value. */
export interface ColumnMapping {
  type: EventColumnType;
  path: (string | number)[];
  nullable: boolean;
}

/** What a framework struct's column mapping can call on. */
export interface ColumnContext {
  args: MoveType[];
  /** The mapping of a type argument. */
  inner: (t: MoveType) => ColumnMapping;
}

/** An event struct to make a table for. */
export interface TableTarget {
  address: string;
  module: string;
  struct: StructAbi;
}

/** Renders event tables, kept out of this module so it stays free of database packages. */
export interface TableWriter {
  /** The import line the rendered section needs. */
  import: string;
  render: (events: TableTarget[], dialect: Dialect) => string;
}

type StructType = Extract<MoveType, { kind: "struct" }>;

/** What a check of a framework struct's value can call on. */
export interface CheckContext {
  args: MoveType[];
  /** A call of a shared helper, on `arg`. */
  use: (helper: Helper, arg: string) => string;
  /** A check of `value` against `t`, a type argument. */
  inner: (t: MoveType, value: string) => string;
  /** A fresh callback parameter name. */
  item: string;
}

/** A framework struct whose JSON is not its fields, so no interface is generated. */
export interface Builtin {
  /** Its TypeScript type, given its type arguments' types. */
  type: (args: string[]) => string;
  check: (value: string, ctx: CheckContext) => string;
  /** An expression for a random value, with `rng` in scope. */
  arbitrary: (ctx: ArbitraryContext) => string;
  /** A JSON Schema of its value. */
  schema: (ctx: SchemaContext) => JsonSchema;
  /** Where its value is stored in an event table; a JSON column when unset. */
  column?: (ctx: ColumnContext) => ColumnMapping;
  /** Its type arguments never appear in its JSON, so their structs are not generated. */
  opaque?: boolean;
}

/** The rules that differ between chains' JSON. */
export interface Dialect {
  builtin: (t: StructType) => Builtin | undefined;
  /** The property an enum value names its variant in. */
  variantKey: string;
  /** Source of `streamdIsBytes`, the check of a `vector<u8>`. */
  bytes: string;
  /** A JSON Schema of a `vector<u8>`. */
  bytesSchema: JsonSchema;
  /** Sources of `streamdAddress` and `streamdBytes`, random values of `address` and `vector<u8>`. */
  arbitraryAddress: string;
  arbitraryBytes: string;
  /** The header line saying how wide integers arrive. */
  note: string;
}

export interface Entry {
  key: string;
  module: ModuleAbi;
  struct: StructAbi;
}

interface ViewEntry {
  module: ModuleAbi;
  view: ViewAbi;
}

interface HandleEntry {
  module: ModuleAbi;
  struct: StructAbi;
  field: string;
  payload: MoveType;
}

const FRAMEWORK = normalizeAddress("0x1")!;
const NARROW = new Set(["u8", "u16", "u32", "i8", "i16", "i32"]);
const DECODABLE = new Set(["u64", "u128", "u256"]);

export const long = (address: string) => normalizeAddress(address) ?? address;
export const moduleKey = (address: string, module: string) => `${long(address)}::${module}`;
export const qualified = (e: Entry) => `${e.module.address}::${e.module.name}::${e.struct.name}`;

const BUILTINS: Record<string, "String" | "Option" | "Object"> = {
  "string::String": "String",
  "option::Option": "Option",
  "object::Object": "Object",
};

function builtin(t: StructType) {
  return long(t.address) === FRAMEWORK ? BUILTINS[`${t.module}::${t.name}`] : undefined;
}

const APTOS_BUILTINS: Record<"String" | "Option" | "Object", Builtin> = {
  String: {
    type: () => "string",
    check: (v) => `typeof ${v} === "string"`,
    arbitrary: (c) => c.use("string"),
    schema: () => ({ type: "string" }),
    column: () => ({ type: "text", path: [], nullable: false }),
  },
  Object: {
    opaque: true,
    column: () => ({ type: "address", path: ["inner"], nullable: false }),
    type: () => "{ inner: string }",
    check: (v, c) => `${c.use("record", v)} && ${c.use("address", `${v}["inner"]`)}`,
    // Parenthesised, since a lambda's `=> { inner: ... }` would be a block, returning undefined.
    arbitrary: (c) => `({ inner: ${c.use("address")} })`,
    schema: () => ({ type: "object", properties: { inner: ADDRESS_SCHEMA }, required: ["inner"] }),
  },
  Option: {
    type: ([inner]) => `{ vec: [] | [${inner}] }`,
    check: (v, c) => {
      const inner = c.inner(c.args[0]!, c.item);
      const vec = `${v}["vec"]`;
      const items = inner === "true" ? "" : ` && ${vec}.every((${c.item}: unknown) => ${inner})`;
      return `${c.use("record", v)} && Array.isArray(${vec}) && ${vec}.length <= 1${items}`;
    },
    arbitrary: (c) => c.use("option", `rng, (rng) => ${c.inner(c.args[0]!)}`),
    schema: (c) => ({
      type: "object",
      properties: { vec: { type: "array", items: c.inner(c.args[0]!), maxItems: 1 } },
      required: ["vec"],
    }),
    column: (c) => {
      const inner = c.inner(c.args[0]!);
      return { type: inner.type, path: ["vec", 0, ...inner.path], nullable: true };
    },
  },
};

export const APTOS: Dialect = {
  builtin: (t) => {
    const kind = builtin(t);
    return kind === undefined ? undefined : APTOS_BUILTINS[kind];
  },
  variantKey: "__variant__",
  bytes: "const streamdIsBytes = (v: unknown) => typeof v === \"string\" && /^0x(?:[0-9a-fA-F]{2})*$/.test(v);",
  bytesSchema: { type: "string", pattern: "^0x(?:[0-9a-fA-F]{2})*$" },
  // The fullnode drops an address's leading zeros: 0x1, and 63 digits one time in sixteen.
  arbitraryAddress:
    "const streamdAddress = (rng: StreamdRng) => `0x${(rng() % 4 === 0 ? BigInt(rng() % 16) : streamdBits(rng, 256)).toString(16)}`;",
  arbitraryBytes: [
    "const streamdBytes = (rng: StreamdRng) =>",
    `  \`0x\${Array.from({ length: ${BYTE_LENGTH} }, () => (rng() % 256).toString(16).padStart(2, "0")).join("")}\`;`,
  ].join("\n"),
  note: "// u64, u128, u256, i64, i128 and i256 values are decimal strings, as the fullnode returns them.",
};

/** The payload type of a legacy `0x1::event::EventHandle<T>` field, if `t` is one. */
const handlePayload = (t: MoveType): MoveType | undefined =>
  t.kind === "struct" && long(t.address) === FRAMEWORK && t.module === "event" && t.name === "EventHandle"
    ? t.args[0]
    : undefined;

const fieldsOf = (s: StructAbi): FieldAbi[] =>
  s.isEnum ? s.variants.flatMap((v) => v.fields) : s.fields;

/** Every struct to generate: the targets' events, then what they reference. */
export async function collect(
  targets: ModuleRef[],
  load: LoadModule,
  { list, handles: withHandles = true, dialect = APTOS }: GenerateOptions,
): Promise<{ entries: Map<string, Entry>; views: ViewEntry[]; handles: HandleEntry[] }> {
  const modules = new Map<string, Promise<ModuleAbi>>();
  const getModule = (address: string, name: string) => {
    const key = moduleKey(address, name);
    if (!modules.has(key)) {
      modules.set(
        key,
        load(address, name).then((abi) => {
          if (moduleKey(abi.address, abi.name) !== key) {
            throw new StreamdError(`Fullnode returned ${abi.address}::${abi.name} for ${address}::${name}`);
          }
          return abi;
        }),
      );
    }
    return modules.get(key)!;
  };

  const entries = new Map<string, Entry>();
  const add = (module: ModuleAbi, struct: StructAbi): Entry[] => {
    const key = `${moduleKey(module.address, module.name)}::${struct.name}`;
    if (entries.has(key)) return [];
    const entry = { key, module, struct };
    entries.set(key, entry);
    return [entry];
  };

  const pending: Entry[] = [];
  const views: ViewEntry[] = [];
  const handles: HandleEntry[] = [];
  const seen = new Set<string>();
  const take = (abi: ModuleAbi): boolean => {
    const events = abi.structs.filter((s) => s.isEvent);
    const held = !withHandles
      ? []
      : abi.structs.flatMap((struct) =>
          struct.isResource && !struct.isEnum
            ? struct.fields.flatMap((f) => {
                const payload = handlePayload(f.type);
                return payload === undefined ? [] : [{ module: abi, struct, field: f.name, payload }];
              })
            : [],
        );
    if (events.length === 0 && abi.views.length === 0 && held.length === 0) return false;
    if (seen.has(moduleKey(abi.address, abi.name))) return true;
    seen.add(moduleKey(abi.address, abi.name));
    for (const s of events) pending.push(...add(abi, s));
    for (const view of abi.views) views.push({ module: abi, view });
    handles.push(...held);
    return true;
  };
  // Start all account listings and independent named module loads up front so independent reads
  // overlap without fetching named modules that a whole-account listing will already supply.
  const listed = new Map<string, Promise<ModuleAbi[]>>();
  if (list !== undefined) {
    for (const { address, module } of targets) {
      if (module !== undefined) continue;
      const account = long(address);
      if (!listed.has(account)) {
        const pendingList = list(address);
        void pendingList.catch(() => {});
        listed.set(account, pendingList);
      }
    }
  }
  for (const { address, module } of targets) {
    if (module !== undefined && !listed.has(long(address))) {
      void getModule(address, module).catch(() => {});
    }
  }
  for (const { address, module } of targets) {
    if (module !== undefined) {
      if (!take(await getModule(address, module))) {
        throw new StreamdError(`Module ${address}::${module} declares no event structs, event handles or view functions`);
      }
      continue;
    }
    if (list === undefined) throw new StreamdError(`No module listing to expand ${address}`);
    let found = false;
    for (const abi of await listed.get(long(address))!) {
      if (long(abi.address) !== long(address)) {
        throw new StreamdError(`Fullnode listed ${abi.address}::${abi.name} for account ${address}`);
      }
      modules.set(moduleKey(abi.address, abi.name), Promise.resolve(abi));
      if (take(abi)) found = true;
    }
    if (!found) {
      throw new StreamdError(`Account ${address} has no modules with event structs, event handles or view functions`);
    }
  }

  const prefetch = (t: MoveType): void => {
    if (t.kind === "vector") {
      prefetch(t.of);
      return;
    }
    if (t.kind !== "struct") return;
    const known = dialect.builtin(t);
    if (known?.opaque) return;
    for (const arg of t.args) prefetch(arg);
    if (known !== undefined) return;
    void getModule(t.address, t.module).catch(() => {});
  };

  const visit = async (owner: Entry, field: string, t: MoveType): Promise<void> => {
    const where = `field ${field} of ${qualified(owner)}`;
    if (t.kind === "unsupported") throw new StreamdError(`Unsupported Move type in ${where}: ${t.text}`);
    if (t.kind === "param" && t.index >= owner.struct.typeParams) {
      throw new StreamdError(`Malformed ABI: ${where} names T${t.index}`);
    }
    if (t.kind === "vector") return visit(owner, field, t.of);
    if (t.kind !== "struct") return;
    const known = dialect.builtin(t);
    if (known?.opaque) return;
    for (const arg of t.args) await visit(owner, field, arg);
    if (known !== undefined) return;
    const abi = await getModule(t.address, t.module);
    const struct = abi.structs.find((s) => s.name === t.name);
    if (struct === undefined) {
      throw new StreamdError(`Struct ${t.name} not found in ${t.address}::${t.module}, needed by ${where}`);
    }
    if (struct.typeParams !== t.args.length) {
      throw new StreamdError(`Malformed ABI: ${where} gives ${t.name} the wrong number of type arguments`);
    }
    const added = add(abi, struct);
    for (const entry of added) {
      for (const f of fieldsOf(entry.struct)) prefetch(f.type);
    }
    pending.push(...added);
  };

  for (const h of handles) prefetch(h.payload);
  for (const entry of pending) {
    for (const f of fieldsOf(entry.struct)) prefetch(f.type);
  }
  for (const h of handles) {
    await visit({ key: "", module: h.module, struct: h.struct }, h.field, h.payload);
  }
  for (let entry = pending.shift(); entry !== undefined; entry = pending.shift()) {
    for (const f of fieldsOf(entry.struct)) await visit(entry, f.name, f.type);
  }
  return { entries, views, handles };
}

const pascal = (snake: string) =>
  snake.split("_").map((p) => p.charAt(0).toUpperCase() + p.slice(1)).join("");

const SHADOWED = new Set([
  "Array",
  "BigInt",
  "HandleEventDescriptor",
  "Math",
  "Number",
  "Object",
  "Record",
  "String",
  "TypeError",
  "Uint8Array",
  "ViewRequest",
  "atob",
  "defineEvent",
]);

// Lowercase names could be TypeScript keywords, T0-style names would shadow type parameters,
// and SHADOWED names would shadow globals or imports the generated code references.
const unsafe = (name: string) => !/^[A-Z]/.test(name) || /^T\d+$/.test(name) || SHADOWED.has(name);

const count = (names: string[]) => {
  const counts = new Map<string, number>();
  for (const n of names) counts.set(n, (counts.get(n) ?? 0) + 1);
  return counts;
};

/**
 * The Move name where it is unique, `<Module>_<Struct>` where two modules share
 * it, and `<Module>_<Struct>_<address>` where even that collides. The underscore
 * keeps qualified names apart from Move's own CamelCase names, and the result
 * depends only on the set of structs, not on the order of the targets.
 */
export function assignNames(entries: Entry[]): Map<string, string> {
  const plain = count(entries.map((e) => e.struct.name));
  const local = entries.map((e) => {
    const name = e.struct.name;
    return plain.get(name) === 1 && !unsafe(name) ? name : `${pascal(e.module.name)}_${name}`;
  });
  const taken = count(local);
  const names = new Map(
    entries.map((e, i) => {
      const name = local[i]!;
      return [e.key, name === e.struct.name || taken.get(name) === 1 ? name : `${name}_${e.module.address}`];
    }),
  );
  if (new Set(names.values()).size !== names.size) {
    throw new StreamdError("Could not give every generated type a distinct name");
  }
  return names;
}

function tsType(t: MoveType, names: Map<string, string>, d: Dialect): string {
  switch (t.kind) {
    case "primitive":
      if (t.name === "bool") return "boolean";
      return NARROW.has(t.name) ? "number" : "string";
    case "param":
      return `T${t.index}`;
    case "vector": {
      if (t.of.kind === "primitive" && t.of.name === "u8") return "string";
      const item = tsType(t.of, names, d);
      return / \| null$/.test(item) ? `(${item})[]` : `${item}[]`;
    }
    case "struct": {
      const known = d.builtin(t);
      if (known?.opaque) return known.type([]);
      const args = t.args.map((a) => tsType(a, names, d));
      if (known !== undefined) return known.type(args);
      const name = names.get(`${moduleKey(t.address, t.module)}::${t.name}`)!;
      return args.length === 0 ? name : `${name}<${args.join(", ")}>`;
    }
    case "unsupported":
      throw new StreamdError(`Unsupported Move type: ${t.text}`);
  }
}

/** The fields `decode` can turn into a `bigint`: signed values are refused by it, so they stay out. */
function decodableFields(struct: Entry["struct"]): string[] {
  return struct.fields
    .filter((f) => f.type.kind === "primitive" && DECODABLE.has(f.type.name))
    .map((f) => f.name);
}

function renderDecodeList(name: string, fields: string[], names: Map<string, string>): string {
  const list = `${name}Decode`;
  const free = [...names.values()].includes(list) ? `${list}_` : list;
  return `export const ${free} = [${fields.map((f) => JSON.stringify(f)).join(", ")}] as const;`;
}

const propertyName = (key: string) => (/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(key) ? key : JSON.stringify(key));

function render(e: Entry, names: Map<string, string>, d: Dialect): string {
  const name = names.get(e.key)!;
  const count = e.struct.typeParams;
  const params = Array.from({ length: count }, (_, i) => `T${i}`);
  const generics = count === 0 ? "" : `<${params.map((p) => `${p} = unknown`).join(", ")}>`;
  const field = (f: FieldAbi) => `${f.name}: ${tsType(f.type, names, d)}`;
  const out = [`/** \`${qualified(e)}\`${e.struct.isEvent ? ", an event" : ""} */`];

  if (e.struct.isEnum) {
    const variants = e.struct.variants.map(
      (v) => `  | { ${[`${propertyName(d.variantKey)}: "${v.name}"`, ...v.fields.map(field)].join("; ")} }`,
    );
    out.push(`export type ${name}${generics} =`, ...(variants.length ? variants : ["  never"]));
    out[out.length - 1] += ";";
  } else {
    out.push(`export interface ${name}${generics} {`, ...e.struct.fields.map((f) => `  ${field(f)};`), "}");
  }

  if (e.struct.isEvent) {
    if (count === 0) {
      out.push(`export const ${name} = defineEvent<${name}>("${qualified(e)}");`);
    } else {
      const args = params.map((p) => p.toLowerCase());
      out.push(
        `export const ${name} = ${generics}(${args.map((a) => `${a}: string`).join(", ")}) =>`,
        `  defineEvent<${name}<${params.join(", ")}>>(\`${qualified(e)}<${args.map((a) => `\${${a}}`).join(", ")}>\`);`,
      );
    }
    const fields = decodableFields(e.struct);
    if (fields.length > 0) out.push(renderDecodeList(name, fields, names));
  }
  return out.join("\n");
}

const camel = (snake: string) => {
  const name = pascal(snake);
  return name.charAt(0).toLowerCase() + name.slice(1);
};

/** The TypeScript type `/view` accepts for `t`, or `undefined` when JSON cannot express it. */
function argumentType(t: MoveType): string | undefined {
  switch (t.kind) {
    case "primitive":
      if (t.name === "signer") return undefined;
      if (t.name === "bool") return "boolean";
      if (t.name === "address") return "string";
      return NARROW.has(t.name) ? "number" : "string | bigint";
    case "param":
      return "unknown";
    case "vector": {
      if (t.of.kind === "primitive" && t.of.name === "u8") return "string";
      const inner = argumentType(t.of);
      if (inner === undefined) return undefined;
      return inner.includes("|") ? `(${inner})[]` : `${inner}[]`;
    }
    case "struct": {
      const kind = builtin(t);
      if (kind === "String" || kind === "Object") return "string";
      if (kind !== "Option") return undefined;
      const inner = argumentType(t.args[0]!);
      return inner === undefined ? undefined : `{ vec: [] | [${inner}] }`;
    }
    case "unsupported":
      return undefined;
  }
}

function renderView({ module, view }: ViewEntry, name: string): string {
  const fn = `${module.address}::${module.name}::${view.name}`;
  const types = view.params.map(argumentType);
  if (types.includes(undefined)) {
    return `// \`${fn}\` takes an argument the JSON view API cannot send, so it has no builder.`;
  }
  const typeArgs = Array.from({ length: view.typeParams }, (_, i) => `t${i}`);
  const args = types.map((_, i) => `arg${i}`);
  const params = [...typeArgs.map((a) => `${a}: string`), ...types.map((t, i) => `arg${i}: ${t}`)];
  return [
    `/** \`${fn}\`, a view */`,
    `export const ${name} = (${params.join(", ")}): ViewRequest => ({`,
    `  function: "${fn}",`,
    `  typeArguments: [${typeArgs.join(", ")}],`,
    `  functionArguments: [${args.join(", ")}],`,
    "});",
  ].join("\n");
}

const usesParam = (t: MoveType): boolean =>
  t.kind === "param" || (t.kind === "vector" && usesParam(t.of)) || (t.kind === "struct" && t.args.some(usesParam));

function renderHandle(h: HandleEntry, name: string, names: Map<string, string>): string {
  const count = h.struct.typeParams;
  const args = Array.from({ length: count }, (_, i) => `t${i}`);
  const payload = tsType(h.payload, names, APTOS);
  const generics = usesParam(h.payload)
    ? `<${Array.from({ length: count }, (_, i) => `T${i} = unknown`).join(", ")}>`
    : "";
  const struct = `${h.module.address}::${h.module.name}::${h.struct.name}`;
  const tag = count === 0 ? `"${struct}"` : `\`${struct}<${args.map((a) => `\${${a}}`).join(", ")}>\``;
  const params = ["accountAddress: string", ...args.map((a) => `${a}: string`)];
  return [
    `/** \`${h.field}\` on \`${struct}\`, a legacy event handle */`,
    `export const ${name} = ${generics}(${params.join(", ")}): HandleEventDescriptor<${payload}> => ({`,
    '  kind: "handle",',
    "  accountAddress,",
    `  eventHandleStruct: ${tag},`,
    `  fieldName: "${h.field}",`,
    "});",
  ].join("\n");
}

const HELPERS = {
  record:
    "const streamdIsRecord = (v: unknown): v is Record<string, unknown> =>\n  typeof v === \"object\" && v !== null && !Array.isArray(v);",
  uint: "const streamdIsUint = (v: unknown) => (typeof v === \"string\" && /^\\d+$/.test(v)) || (typeof v === \"bigint\" && v >= 0n);",
  int: "const streamdIsInt = (v: unknown) => (typeof v === \"string\" && /^-?\\d+$/.test(v)) || typeof v === \"bigint\";",
  address: "const streamdIsAddress = (v: unknown) => typeof v === \"string\" && /^0x[0-9a-fA-F]{1,64}$/.test(v);",
  bytes: APTOS.bytes,
} as const;
export type Helper = keyof typeof HELPERS;

const SIGNED_WIDE = new Set(["i64", "i128", "i256"]);

/**
 * A boolean expression checking `value` against `t`, as the fullnode writes it
 * in JSON; `depth` keeps nested callbacks' parameter names apart.
 */
function check(t: MoveType, value: string, guards: Map<string, string>, used: Set<Helper>, d: Dialect, depth = 0): string {
  const use = (helper: Helper, arg = value) => (used.add(helper), `streamd${helper === "record" ? "IsRecord" : `Is${pascal(helper)}`}(${arg})`);
  switch (t.kind) {
    case "primitive":
      if (t.name === "bool") return `typeof ${value} === "boolean"`;
      if (NARROW.has(t.name)) return `Number.isInteger(${value})`;
      if (DECODABLE.has(t.name)) return use("uint");
      if (SIGNED_WIDE.has(t.name)) return use("int");
      return use("address");
    case "param":
      // A type argument is only known at runtime, so its values are not checked.
      return "true";
    case "vector": {
      if (t.of.kind === "primitive" && t.of.name === "u8") return use("bytes");
      const item = `v${depth}`;
      const inner = check(t.of, item, guards, used, d, depth + 1);
      // A vector of a type parameter checks nothing per item, and an unused callback parameter fails noUnusedParameters.
      return inner === "true" ? `Array.isArray(${value})` : `Array.isArray(${value}) && ${value}.every((${item}: unknown) => ${inner})`;
    }
    case "struct": {
      const known = d.builtin(t);
      if (known !== undefined) {
        const inner = (arg: MoveType, v: string) => check(arg, v, guards, used, d, depth + 1);
        return known.check(value, { args: t.args, use, inner, item: `v${depth}` });
      }
      return `${guards.get(`${moduleKey(t.address, t.module)}::${t.name}`)!}(${value})`;
    }
    case "unsupported":
      throw new StreamdError(`Unsupported Move type: ${t.text}`);
  }
}

function renderGuard(e: Entry, name: string, guard: string, guards: Map<string, string>, used: Set<Helper>, d: Dialect): string {
  const field = (f: FieldAbi) => check(f.type, `value[${JSON.stringify(f.name)}]`, guards, used, d);
  const all = (fields: FieldAbi[], first: string) =>
    [first, ...fields.map(field).filter((c) => c !== "true")].join(" && ");
  used.add("record");
  const doc = `/** Whether \`value\` has the shape of \`${qualified(e)}\`; extra fields pass, type arguments are not checked. */`;
  if (!e.struct.isEnum) {
    return [doc, `export function ${guard}(value: unknown): value is ${name} {`, `  return ${all(e.struct.fields, "streamdIsRecord(value)")};`, "}"].join("\n");
  }
  const cases = e.struct.variants.map((v) => {
    const checks = all(v.fields, "").replace(/^ && /, "");
    return `    case ${JSON.stringify(v.name)}:\n      return ${checks || "true"};`;
  });
  return [
    doc,
    `export function ${guard}(value: unknown): value is ${name} {`,
    "  if (!streamdIsRecord(value)) return false;",
    `  switch (value[${JSON.stringify(d.variantKey)}]) {`,
    ...cases,
    "    default:",
    "      return false;",
    "  }",
    "}",
  ].join("\n");
}

/**
 * `<Struct>_<Field>` where unique, `<Module>_<Struct>_<Field>` where two modules
 * share it, and the address appended where even that collides.
 */
function handleNames(handles: HandleEntry[], taken: Set<string>): string[] {
  const plain = handles.map((h) => `${h.struct.name}_${pascal(h.field)}`);
  const counts = count(plain);
  const names = handles.map((h, i) =>
    counts.get(plain[i]!) === 1 && !taken.has(plain[i]!) ? plain[i]! : `${pascal(h.module.name)}_${plain[i]}`,
  );
  const again = count(names);
  return names.map((name, i) => (again.get(name) === 1 && !taken.has(name) ? name : `${name}_${handles[i]!.module.address}`));
}

/** `<function>View` where unique, `<module>_<function>View` where two targets share it. */
function viewNames(views: ViewEntry[]): string[] {
  const plain = count(views.map((v) => v.view.name));
  const names = views.map(({ module, view }) =>
    plain.get(view.name) === 1 ? `${camel(view.name)}View` : `${camel(module.name)}_${camel(view.name)}View`,
  );
  const taken = count(names);
  return names.map((name, i) => (taken.get(name) === 1 ? name : `${name}_${views[i]!.module.address}`));
}

/**
 * `<module>Events` where unique, the address appended where two targets share a module name,
 * then `_` until clear of every other generated or imported name.
 */
function unionNames(modules: ModuleAbi[], taken: Set<string>): string[] {
  const plain = modules.map((m) => `${camel(m.name)}Events`);
  const counts = count(plain);
  return modules.map((m, i) => {
    let name = counts.get(plain[i]!) === 1 ? plain[i]! : `${plain[i]}_${m.address}`;
    while (taken.has(name)) name += "_";
    taken.add(name);
    return name;
  });
}

function renderUnion(module: ModuleAbi, name: string, members: Entry[], names: Map<string, string>): string {
  return [
    `/** Every non-generic event of \`${module.address}::${module.name}\`, narrowing on \`event.type\` */`,
    `export const ${name} = defineEvents({`,
    ...members.map((e) => `  "${qualified(e)}": ${names.get(e.key)!},`),
    "});",
  ].join("\n");
}

/**
 * TypeScript source declaring a type and a `defineEvent` descriptor for every
 * event struct in `targets`, plus types for the structs they reference, a
 * `ViewRequest` builder for each of their `#[view]` functions, and a `handle`
 * descriptor builder for each `EventHandle` field of their resources.
 */
export async function generateEventTypes(
  targets: ModuleRef[],
  load: LoadModule,
  options: GenerateOptions = {},
): Promise<string> {
  const dialect = options.dialect ?? APTOS;
  const collected = await collect(targets, load, options);
  const entries = [...collected.entries.values()].sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  const key = ({ module, view }: ViewEntry) => `${moduleKey(module.address, module.name)}::${view.name}`;
  const views = collected.views.sort((a, b) => (key(a) < key(b) ? -1 : key(a) > key(b) ? 1 : 0));
  const names = assignNames(entries);
  const builders = viewNames(views);
  const handleKey = (h: HandleEntry) => `${moduleKey(h.module.address, h.module.name)}::${h.struct.name}::${h.field}`;
  const handles = collected.handles.sort((a, b) => (handleKey(a) < handleKey(b) ? -1 : handleKey(a) > handleKey(b) ? 1 : 0));
  const handleBuilders = handleNames(handles, new Set([...names.values(), ...builders]));
  const taken = new Set([...names.values(), ...builders, ...handleBuilders]);
  const guards = new Map<string, string>();
  if (options.validators) {
    for (const e of entries) {
      let guard = `is${names.get(e.key)!}`;
      while (taken.has(guard)) guard += "_";
      taken.add(guard);
      guards.set(e.key, guard);
    }
  }
  if (options.tables !== undefined) {
    const clash = entries.find((e) => names.get(e.key) === "StreamdEventTable");
    if (clash !== undefined) throw new StreamdError(`${qualified(clash)} is named StreamdEventTable, which the generated tables use`);
  }
  const generators = new Map<string, string>();
  if (options.arbitraries) {
    const reserved = new Set(["StreamdRng", "StreamdEvent", "ModuleEventDescriptor"]);
    const clash = entries.find((e) => reserved.has(names.get(e.key)!));
    if (clash !== undefined) {
      throw new StreamdError(`${qualified(clash)} is named ${names.get(clash.key)}, which the generated generators use`);
    }
    for (const e of entries) {
      let generator = `arbitrary${names.get(e.key)!}`;
      while (taken.has(generator)) generator += "_";
      taken.add(generator);
      generators.set(e.key, generator);
    }
  }
  const byModule = new Map<string, Entry[]>();
  for (const e of entries) {
    if (!e.struct.isEvent || e.struct.typeParams > 0) continue;
    const key = moduleKey(e.module.address, e.module.name);
    byModule.set(key, [...(byModule.get(key) ?? []), e]);
  }
  const unionMembers = [...byModule.values()];
  const unions = unionNames(unionMembers.map((m) => m[0]!.module), new Set([...taken, "defineEvent", "defineEvents"]));
  const used = new Set<Helper>();
  const checks = options.validators ? entries.map((e) => renderGuard(e, names.get(e.key)!, guards.get(e.key)!, guards, used, dialect)) : [];
  const arbitrary = arbitraryWriter(dialect, (t) => generators.get(`${moduleKey(t.address, t.module)}::${t.name}`)!);
  const arbitraries = options.arbitraries
    ? entries.map((e) => arbitrary.render({ qualified: qualified(e), type: names.get(e.key)!, generator: generators.get(e.key)!, struct: e.struct }))
    : [];
  const hasEvents = entries.some((e) => e.struct.isEvent);
  const header = [
    `// Generated by streamd codegen from the on-chain ABIs of ${targets
      .map((t) => (t.module === undefined ? t.address : `${t.address}::${t.module}`))
      .join(", ")}.`,
    "// Do not edit: regenerate after a module upgrade.",
    dialect.note,
    ...(hasEvents ? [`import { defineEvent${unions.length > 0 ? ", defineEvents" : ""} } from "@streamd/core";`] : []),
    ...(options.arbitraries && hasEvents ? ['import type { ModuleEventDescriptor, StreamdEvent } from "@streamd/core";'] : []),
    ...(views.length > 0 ? ['import type { ViewRequest } from "@streamd/core";'] : []),
    ...(handles.length > 0 ? ['import type { HandleEventDescriptor } from "@streamd/core";'] : []),
    ...(options.tables !== undefined ? [options.tables.import] : []),
  ];
  const events = entries.filter((e) => e.struct.isEvent).map((e) => ({ address: e.module.address, module: e.module.name, struct: e.struct }));
  const sections = [
    header.join("\n"),
    ...entries.map((e) => render(e, names, dialect)),
    ...unionMembers.map((m, i) => renderUnion(m[0]!.module, unions[i]!, m, names)),
    ...views.map((v, i) => renderView(v, builders[i]!)),
    ...handles.map((h, i) => renderHandle(h, handleBuilders[i]!, names)),
    ...(checks.length > 0 ? [(Object.keys(HELPERS) as Helper[]).filter((h) => used.has(h)).map((h) => (h === "bytes" ? dialect.bytes : HELPERS[h])).join("\n"), ...checks] : []),
    ...(options.arbitraries ? [...arbitrary.preamble(hasEvents), ...arbitraries] : []),
    ...(options.tables !== undefined ? [options.tables.render(events, dialect)] : []),
  ];
  return `${sections.join("\n\n")}\n`;
}
