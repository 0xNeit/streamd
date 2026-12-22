import type { EventDescriptor, StreamdClient, TransactionGroup } from "@streamd/core";
import type { QueryOptions, TailOptions } from "./args.js";
import { readCursor } from "./cursor-file.js";
import { filterPredicate } from "./filter.js";
import { message } from "./format.js";
import { fromArray, runWalk } from "./records.js";
import type { RecordsIO } from "./records.js";
import { TAIL_CURSOR_PREFIX } from "./tail.js";
import { viewRequest } from "./view.js";

/** One line per transaction; its events keep every field `tail` prints, bigints as decimal strings. */
export function formatGroup(group: TransactionGroup): string {
  const { version, transactionHash, sender, senderName, timestamp, entryFunction, events } = group;
  return JSON.stringify({ version, transactionHash, sender, senderName, timestamp, entryFunction, events }, (_key, v: unknown) =>
    typeof v === "bigint" ? v.toString() : v,
  );
}

/**
 * `tail` and `query` under `--by-transaction`: whole transactions, followed
 * through `onTransaction` or read through `getTransactions`. Exit codes are
 * `runRecords`'.
 */
export async function runGrouped(
  options: (TailOptions | QueryOptions) & { byTransaction: readonly EventDescriptor[] },
  io: RecordsIO<Pick<StreamdClient, "onTransaction" | "getTransactions">>,
): Promise<number> {
  const { byTransaction, filter, decode, withNames, view } = options;
  const cursorFile = "cursorFile" in options ? options.cursorFile : undefined;
  if (cursorFile !== undefined) {
    try {
      if (readCursor(cursorFile)?.startsWith(TAIL_CURSOR_PREFIX)) {
        io.error(`streamd: ${cursorFile} was saved by tail without --by-transaction, which can stop inside a transaction; use another --cursor-file`);
        return 1;
      }
    } catch (err) {
      io.error(`streamd: cannot read cursor file: ${message(err)}`);
      return 1;
    }
  }
  const narrowing = {
    ...(decode !== undefined && { decode }),
    ...(filter !== undefined && { where: filterPredicate(filter) }),
    ...(withNames && { withNames: true as const }),
    ...(view !== undefined && { withState: viewRequest(view) }),
  };
  const { client } = io;
  const from = byTransaction.length === 1 ? byTransaction[0]! : byTransaction;
  return runWalk<TransactionGroup>(
    options,
    {
      follow: (callback, listener) => client.onTransaction(from, callback, { ...narrowing, ...listener }),
      range: (range) => fromArray(client.getTransactions(from, { ...narrowing, ...range })),
      format: formatGroup,
    },
    io,
  );
}
