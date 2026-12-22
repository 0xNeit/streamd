import type { AccountEventDescriptor, EventAdapter, EventFilter, FetchOptions, StreamdEvent, SubscriptionOptions, Transfer } from "@streamd/core";
import type { SuiAccountPage, SuiAdapter } from "./adapter.js";
import { balanceChanges } from "./explain.js";
import { TRANSFER_DESCRIPTOR, transferSource } from "./transfers.js";

/** One coin type's net change for the account across a transaction's transfers. */
export interface SuiBalanceDelta {
  /** A coin type in long form. */
  asset: string;
  /** Positive when the account gained. */
  delta: bigint;
}

/**
 * One transaction that affected an account, the `data` of the records
 * `activity` and `getActivity` deliver; the record's envelope carries the
 * transaction's digest, sender, timestamp and call.
 */
export interface SuiActivity {
  /** `sent` when the account is the transaction's sender; anything else that affected it is `received`. */
  direction: "sent" | "received";
  /** The transaction's transfers whose `from` or `to` is the account, paired as `transfers()` pairs them. */
  transfers: Transfer[];
  /** Net per coin type over `transfers`, in order of first appearance, zero nets left out. The gas fee is not in it. */
  balanceChanges: SuiBalanceDelta[];
  /** Every event the transaction emitted, in `eventIndex` order; empty for a plain coin transfer. */
  events: StreamdEvent[];
  /**
   * Under `withNames`, the SuiNS primary name (`null` for none) of the account,
   * the sender and every `from` and `to` in `transfers`, keyed by long-form address.
   */
  names?: Record<string, string | null>;
}

export interface SuiActivityOptions {
  /** Adds `symbol` and `decimals` to the records in `transfers`, as `SuiTransferOptions.withAssetInfo`. */
  withAssetInfo?: boolean;
}

/** Options for `SuiClient.activity`. */
export type SuiActivityListenerOptions = SubscriptionOptions & SuiActivityOptions;

/** Filter for `SuiClient.getActivity`. */
export type SuiActivityFilter = EventFilter & SuiActivityOptions;

/** What activity walks run under, `account` the address or name as given; `activitySource` answers it. */
export function activityDescriptor(account: string): AccountEventDescriptor {
  return { kind: "account", accountAddress: account, received: true };
}

/**
 * `sui`'s transactions affecting `account` as an `EventAdapter` of activity
 * records. Transfers pass through `transferSource`, for its coin details and
 * its handling of a page overtaken by a newer one.
 */
export function activitySource(
  sui: SuiAdapter,
  account: () => Promise<string>,
  withAssetInfo?: boolean,
  requestTimeout?: number,
  name?: (address: string) => Promise<string | null>,
): EventAdapter {
  // transferSource hands its feed the options object of the call, which keys the page read for it.
  const pages = new WeakMap<FetchOptions, { who: string; page: SuiAccountPage }>();
  const feed: EventAdapter = {
    fetchEvents: async (_descriptor, options) => {
      const who = await account();
      const page = await sui.fetchActivity(options, who);
      pages.set(options, { who, page });
      return { ...page, events: page.events.flatMap((e) => e.data.transfers) };
    },
  };
  const transfers = transferSource(sui, {}, withAssetInfo, requestTimeout, feed);
  return {
    ...transfers,
    fetchEvents: async (_descriptor, options) => {
      const key = { ...options };
      const moved = (await transfers.fetchEvents(TRANSFER_DESCRIPTOR, key)).events as StreamdEvent<Transfer>[];
      const { who, page } = pages.get(key)!;
      const events: StreamdEvent<SuiActivity>[] = [];
      for (const record of page.events) {
        const own = moved.filter((t) => t.version === record.version).map((t) => t.data);
        const data: SuiActivity = {
          direction: record.sender === who ? "sent" : "received",
          transfers: own,
          balanceChanges: balanceChanges(own).flatMap(({ account: owner, asset, delta }) => (owner === who ? [{ asset, delta }] : [])),
          events: record.data.events,
        };
        if (name !== undefined) {
          const addresses = new Set([who, record.sender, ...own.flatMap((t) => [t.from, t.to])]);
          addresses.delete(undefined);
          data.names = Object.fromEntries(await Promise.all([...addresses].map(async (a) => [a!, await name(a!)] as const)));
        }
        events.push({ ...record, data });
      }
      return { ...page, events };
    },
  };
}
