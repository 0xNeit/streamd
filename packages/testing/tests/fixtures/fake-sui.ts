#!/usr/bin/env bun
// Stands in for the sui CLI. FAKE_SUI picks the behaviour: ready (default), exit, never, no-money, compile-error, bad-build.
import { existsSync, readFileSync } from "node:fs";
const args = process.argv.slice(2);
const mode = process.env.FAKE_SUI ?? "ready";
const config = process.env.SUI_CONFIG_DIR ?? "";
const log = process.env.FAKE_SUI_LOG;
if (log !== undefined) {
  await Bun.write(log, JSON.stringify({ args, config, temp: process.env.TMPDIR, yaml: existsSync(config) ? readFileSync(`${config}/client.yaml`, "utf8") : "" }));
}

if (args[0] === "start") {
  if (mode === "exit") {
    console.error("Address already in use");
    process.exit(1);
  }
  const port = Number(args.find((a) => a.startsWith("--with-faucet="))!.split(":").at(-1));
  Bun.serve({
    port,
    hostname: "127.0.0.1",
    fetch: (req) =>
      req.method === "GET"
        ? new Response("OK", { status: mode === "never" ? 503 : 200 })
        : Response.json({ status: { Failure: { internal: "no money" } }, coins_sent: null }),
  });
  process.on("SIGINT", () => {});
}

if (args[0] === "move") {
  if (mode === "compile-error") {
    console.error("error[E03002]: unbound module");
    process.exit(1);
  }
  console.log("a notice before the build");
  console.log(mode === "bad-build" ? "{}" : JSON.stringify({ modules: ["oRzrCw=="], dependencies: ["0x1", "0x2"], digest: [] }));
}
export {};
