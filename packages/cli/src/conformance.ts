import { checkAdapter } from "@streamd/core";
import type { AdapterCheckReport, EventAdapter } from "@streamd/core";
import type { ConformanceOptions } from "./args.js";
import { message } from "./format.js";

export interface ConformanceIO {
  adapter: EventAdapter;
  write(line: string): void;
  /** Reports one diagnostic message, without a trailing newline. */
  error(message: string): void;
}

/**
 * Runs `checkAdapter` and prints one JSON line per rule, then a summary,
 * resolving to the exit code: 0 when no rule failed, 1 otherwise. A source
 * that cannot be read is a failed rule.
 */
export async function runConformance(options: ConformanceOptions, io: ConformanceIO): Promise<number> {
  const { descriptor, fromVersion, maxPages, limit } = options;
  let report: AdapterCheckReport;
  try {
    report = await checkAdapter(io.adapter, descriptor, {
      ...(fromVersion !== undefined && { fromVersion }),
      ...(maxPages !== undefined && { maxPages }),
      ...(limit !== undefined && { limit }),
    });
  } catch (err) {
    io.error(`streamd: ${message(err)}`);
    return 1;
  }
  const line = (value: unknown) => io.write(`${JSON.stringify(value)}\n`);
  const count = { pass: 0, fail: 0, skip: 0 };
  for (const { name, status, message: reason } of report.results) {
    count[status]++;
    line({ kind: "rule", rule: name, status, ...(reason !== undefined && { message: reason }) });
  }
  line({ kind: "summary", ok: report.ok, ...count, pagesFetched: report.pagesFetched });
  return report.ok ? 0 : 1;
}
