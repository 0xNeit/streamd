import { count, groupBy, sum } from "@streamd/core";
import type { EventFilter, StreamdEvent } from "@streamd/core";
import type { CountOptions } from "./args.js";
import { filterPredicate } from "./filter.js";
import { message } from "./format.js";
import type { QueryIO } from "./query.js";

const RETRIES = 5;

interface Row {
  count: bigint;
  sum: bigint;
}

/** One event's own row by group, or under `undefined` without `--group-by`; undefined when it has no such field. */
function rowReader({ sum: path, groupBy: by }: CountOptions): (event: StreamdEvent) => { group: string | undefined; row: Row } | undefined {
  const counted = count();
  const summed = path === undefined ? undefined : sum(path);
  const rowOf = (event: StreamdEvent): Row => ({ count: counted(0n, event), sum: summed?.(0n, event) ?? 0n });
  if (by === undefined) return (event) => ({ group: undefined, row: rowOf(event) });
  // Folded into an empty map each time, since groupBy copies its map per event and a long range would pay for that.
  const grouped = groupBy(by, counted);
  return (event) => {
    const [entry] = grouped(new Map(), event);
    return entry === undefined ? undefined : { group: entry[0], row: rowOf(event) };
  };
}

/**
 * Folds a closed range into one JSON line, or one per group, printed once the
 * range is read. Resolves to the exit code: 0 when printed, 1 when the read,
 * a write or a field fails, 130 when interrupted, since a partial total would
 * look like a whole one.
 */
export async function runCount(options: CountOptions, io: QueryIO): Promise<number> {
  const { fromVersion, fromTime, toVersion, filter: narrow, decode } = options;
  const filter: EventFilter = {
    ...(fromVersion !== undefined && { fromVersion }),
    ...(fromTime !== undefined && { fromTime }),
    toVersion,
    retries: RETRIES,
    signal: io.signal,
    ...(decode !== undefined && { decode }),
    ...(narrow !== undefined && { where: filterPredicate(narrow) }),
  };
  const rows = new Map<string | undefined, Row>();
  if (options.groupBy === undefined) rows.set(undefined, { count: 0n, sum: 0n });
  let ungrouped = 0;
  try {
    const read = rowReader(options);
    for await (const event of io.client.iterateEvents(options.descriptor, filter)) {
      const one = read(event);
      if (one === undefined) {
        ungrouped++;
        continue;
      }
      const total = rows.get(one.group);
      if (total === undefined) rows.set(one.group, one.row);
      else {
        total.count += one.row.count;
        total.sum += one.row.sum;
      }
    }
    if (io.signal.aborted) return 130;
    const by = options.sum === undefined ? "count" : "sum";
    const sorted = [...rows].sort(([a = "", x], [b = "", y]) => (x[by] !== y[by] ? (x[by] > y[by] ? -1 : 1) : a < b ? -1 : 1));
    for (const [group, row] of sorted) {
      await io.write(`${JSON.stringify({ group, count: `${row.count}`, ...(options.sum !== undefined && { sum: `${row.sum}` }) })}\n`);
    }
    if (ungrouped > 0) io.error(`streamd: ${ungrouped} event(s) without ${JSON.stringify(options.groupBy)} are in no group`);
    return 0;
  } catch (err) {
    if (io.signal.aborted) return 130;
    io.error(`streamd: ${message(err)}`);
    return 1;
  }
}
