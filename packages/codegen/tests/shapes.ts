import { parseModuleAbi } from "../src/abi.js";

export const DEX = "0x00000000000000000000000000000000000000000000000000000000000cafe0";

export const struct = (name: string, fields: [string, string][], isEvent = false, typeParams = 0) => ({
  name,
  is_event: isEvent,
  is_enum: false,
  generic_type_params: Array.from({ length: typeParams }, () => ({ constraints: [] })),
  fields: fields.map(([n, type]) => ({ name: n, type })),
  variants: [],
});

/** One module with every kind of field the generator handles. */
export const shapes = parseModuleAbi({
  abi: {
    address: DEX,
    name: "shapes",
    structs: [
      struct("Everything", [
        ["small", "u8"], ["mid", "u16"], ["wide", "u32"], ["signed", "i32"], ["tiny", "i8"], ["big", "u128"], ["huge", "u256"],
        ["amount", "u64"], ["neg", "i64"], ["flag", "bool"], ["who", "address"], ["bytes", "vector<u8>"],
        ["name", "0x1::string::String"], ["maybe", "0x1::option::Option<u64>"], ["obj", "0x1::object::Object<0x1::object::ObjectCore>"],
        ["list", "vector<vector<u16>>"], ["inner", `${DEX}::shapes::Inner`], ["boxed", `${DEX}::shapes::Boxed<u64, bool>`],
        ["pick", `${DEX}::shapes::Pick`], ["picks", `vector<0x1::option::Option<${DEX}::shapes::Pick>>`], ["empty", `${DEX}::shapes::Empty`],
        ["objs", "vector<0x1::object::Object<0x1::object::ObjectCore>>"], ["boxedObj", `${DEX}::shapes::Boxed<0x1::object::Object<0x1::object::ObjectCore>, u8>`], ["maybeObj", "0x1::option::Option<0x1::object::Object<0x1::object::ObjectCore>>"],
      ], true),
      struct("Inner", [["x", "u64"], ["names", "vector<0x1::string::String>"]]),
      // T1 is phantom: no field mentions it.
      struct("Boxed", [["item", "T0"], ["items", "vector<T0>"], ["count", "u64"]], false, 2),
      struct("Empty", []),
      // T0 reaches a field only through Object<T0>, which generates nothing from it.
      struct("Holder", [["obj", "0x1::object::Object<T0>"], ["n", "u8"]], true, 1),
      struct("Opts", [["xs", "vector<0x1::option::Option<T0>>"], ["o", "0x1::option::Option<T0>"]], true, 1),
      struct("Proto", [["__proto__", "u8"]], true),
      struct("Moved", [["boxed", `${DEX}::shapes::Boxed<T0, u8>`]], true, 1),
      {
        name: "Pick", is_event: false, is_enum: true, generic_type_params: [], fields: [],
        variants: [{ name: "None", fields: [] }, { name: "Some", fields: [{ name: "amount", type: "u64" }] }],
      },
    ],
  },
});
