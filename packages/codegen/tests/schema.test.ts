import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Ajv2020 } from "ajv/dist/2020.js";
import { parseModuleAbi } from "../src/abi.js";
import type { ModuleAbi } from "../src/abi.js";
import { generateEventTypes } from "../src/codegen.js";
import { generateJsonSchema } from "../src/schema.js";
import { DEX, shapes, struct } from "./shapes.js";

const loader = (...abis: ModuleAbi[]) => async (_address: string, module: string) => abis.find((a) => a.name === module)!;
const only = (structs: unknown[], name = "m") => parseModuleAbi({ abi: { address: DEX, name, structs } });
const write = async (abi: ModuleAbi) => JSON.parse(await generateJsonSchema([{ address: abi.address, module: abi.name }], loader(abi)));

function compile(schema: { $defs: Record<string, unknown> }) {
  // Without ownProperties, Ajv finds a missing __proto__ field on Object.prototype.
  const ajv = new Ajv2020({ strict: true, strictTypes: false, ownProperties: true });
  const event = ajv.compile({ ...schema, $id: "s" });
  return { event, def: (name: string) => ajv.compile({ $ref: `s#/$defs/${name}` }) };
}

describe("generateJsonSchema", () => {
  it("accepts every random payload the generated generators make, and refuses broken ones", async () => {
    const targets = [{ address: DEX, module: "shapes" }];
    const dir = mkdtempSync(join(fileURLToPath(new URL("..", import.meta.url)), ".arbitraries-"));
    try {
      const file = join(dir, "shapes.ts");
      writeFileSync(file, await generateEventTypes(targets, loader(shapes), { arbitraries: true }));
      const mod = (await import(file)) as Record<string, (...args: any[]) => any>;
      const { event, def } = compile(await write(shapes));
      const rng = mod.streamdRng!(5);
      const u8 = (r: () => number) => r() % 256;
      const everything = def("Everything");
      const others = [def("Holder"), def("Opts"), def("Proto"), def("Moved"), def("Pick"), def("Empty")] as const;
      for (let i = 0; i < 3000; i++) {
        const data = mod.arbitraryEverything!(rng);
        if (!everything(data)) throw new Error(JSON.stringify(everything.errors));
        const values = [mod.arbitraryHolder!(rng, u8), mod.arbitraryOpts!(rng, u8), mod.arbitraryProto!(rng), mod.arbitraryMoved!(rng, u8), mod.arbitraryPick!(rng), mod.arbitraryEmpty!(rng)];
        values.forEach((value, n) => expect(others[n]!(value)).toBe(true));
      }
      const good = mod.arbitraryEverything!(rng);
      expect(event({ type: `${DEX}::shapes::Everything`, data: good, version: "5", eventIndex: 0 })).toBe(true);
      expect(event({ type: `${DEX}::shapes::Inner`, data: good })).toBe(false);
      expect(event({ type: `${DEX}::shapes::Holder<u8>`, data: { obj: { inner: "0x1" }, n: 1 } })).toBe(true);
      expect(event({ type: `${DEX}::shapes::Holder`, data: { obj: { inner: "0x1" }, n: 1 } })).toBe(false);
      const broken: [string, unknown][] = [
        ["small", 256], ["small", -1], ["small", "1"], ["small", 1.5], ["tiny", 128], ["tiny", -129], ["amount", 5], ["amount", "05"], ["amount", "-1"], ["amount", "1".repeat(21)],
        ["neg", "-0"], ["neg", "1".repeat(20)], ["huge", "1".repeat(79)], ["flag", "true"], ["who", "1"], ["who", `0x${"1".repeat(65)}`], ["bytes", "0x1"], ["name", 1],
        ["maybe", { vec: ["1", "2"] }], ["maybe", null], ["obj", "0x1"], ["list", [["1"]]], ["inner", { x: "1" }], ["pick", { __variant__: "Other" }], ["pick", { __variant__: "Some" }], ["small", undefined],
      ];
      for (const [field, value] of broken) expect([field, value, everything(JSON.parse(JSON.stringify({ ...good, [field]: value })))]).toEqual([field, value, false]);
      expect(def("Proto")({})).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("covers a handle's payload, which the ABI does not mark as an event", async () => {
    const held = { ...struct("Store", [["sent", `0x1::event::EventHandle<${DEX}::m::Sent>`]]), abilities: ["key"] };
    const { event } = compile(await write(only([held, struct("Sent", [["n", "u64"]])])));
    expect(event({ type: `${DEX}::m::Sent`, data: { n: "1" } })).toBe(true);
    expect(event({ type: `${DEX}::m::Store`, data: {} })).toBe(false);
  });

  it("names definitions as the TypeScript does, titled by Move type, whatever the order of the targets", async () => {
    const a = only([struct("Same", [["n", "u8"]], true)], "a_one");
    const b = only([struct("Same", [["n", "u8"]], true)], "b_two");
    const targets = [a, b].map((m) => ({ address: DEX, module: m.name }));
    const text = await generateJsonSchema(targets, loader(a, b));
    expect(JSON.parse(text).$defs).toMatchObject({ AOne_Same: { title: `${DEX}::a_one::Same` }, BTwo_Same: { title: `${DEX}::b_two::Same` } });
    const comment = /"\$comment".*/;
    expect((await generateJsonSchema([...targets].reverse(), loader(a, b))).replace(comment, "")).toBe(text.replace(comment, ""));
  });

  it("refuses targets with no events", async () => {
    const views = { ...only([struct("Plain", [["n", "u8"]])]), views: [{ name: "get", params: [], typeParams: 0 }] } as unknown as ModuleAbi;
    await expect(write(views)).rejects.toThrow(/declare no events/);
  });
});
