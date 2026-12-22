import { StreamdError, checkpointedSubscription, requireEventTables } from "@streamd/core";
import type {
  EventCallback,
  EventDescriptor,
  EventTable,
  PointsFold,
  PointsState,
  ReduceOptions,
  Reduction,
  StreamdClient,
  StreamdEvent,
  Subscription,
  SubscriptionOptions,
  Transfer,
} from "@streamd/core";
import type { PostgresEventStore, StoredSale, StoredSwap } from "./store.js";

export interface StoreEventsOptions extends SubscriptionOptions {
  /** The name the subscription's cursor is saved under, so a restart resumes from it. */
  name: string;
}

/** Anything with a chain client's `transfers()`: `AptosClient` and `SuiClient` both fit. */
export interface TransferClient<O extends SubscriptionOptions = SubscriptionOptions> {
  transfers(callback: EventCallback<Transfer>, options?: O): Subscription;
}

/** The client's own `transfers()` options, plus the `name` its cursor is saved under. */
export type StoreTransfersOptions<O extends SubscriptionOptions = SubscriptionOptions> = O & { name: string };

/** Anything with `AptosClient`'s `swaps()`. */
export interface SwapClient<O extends SubscriptionOptions = SubscriptionOptions> {
  swaps(callback: EventCallback<StoredSwap>, options?: O): Subscription;
}

/** The client's own `swaps()` options, plus the `name` its cursor is saved under. */
export type StoreSwapsOptions<O extends SubscriptionOptions = SubscriptionOptions> = O & { name: string };

/** Anything with `AptosClient`'s `sales()`. */
export interface SaleClient<O extends SubscriptionOptions = SubscriptionOptions> {
  sales(callback: EventCallback<StoredSale>, options?: O): Subscription;
}

/** The client's own `sales()` options, plus the `name` its cursor is saved under. */
export type StoreSalesOptions<O extends SubscriptionOptions = SubscriptionOptions> = O & { name: string };

// Transfer cursors are saved apart from event cursors of the same name.
const TRANSFER_CURSOR_PREFIX = "transfers:";
const SWAP_CURSOR_PREFIX = "swaps:";
const SALE_CURSOR_PREFIX = "sales:";
const TABLE_CURSOR_PREFIX = "tables:";
const POINTS_CURSOR_PREFIX = "points:";

/** `reduce()`'s options but `cursor`, which comes from the store, plus the leaderboard's `name`. */
export type StorePointsOptions<TEvent = StreamdEvent> = Omit<ReduceOptions<PointsState, unknown, TEvent>, "cursor"> & {
  name: string;
};

/**
 * An `onBatch` subscription writing each batch to `store` together with the
 * subscription's cursor, in one statement. It resumes from the cursor saved
 * under `options.name` unless `options.cursor` is given, which is why it
 * resolves rather than returning at once. The saved cursor is the one before
 * the batch, then the one after it once the poller has moved on; a restart
 * between the two reads the batch again and the upsert absorbs it. The cursor
 * is also saved on first catching up, which fixes a relative or head start
 * before any event matches. A failed write reaches `onError` and ends the
 * subscription before its cursor moves past the batch; start it again to retry.
 * A `resource` descriptor's changes are stored with its address, so a
 * `PostgresStoreAdapter` can serve the descriptor back.
 */
export async function storeEvents(
  client: StreamdClient,
  store: PostgresEventStore,
  descriptor: EventDescriptor,
  options: StoreEventsOptions,
): Promise<Subscription> {
  const { name, ...listener } = options;
  // A resource change carries only its type, so the address comes from the descriptor.
  const written = descriptor?.kind === "resource" ? { accountAddress: descriptor.accountAddress } : undefined;
  return checkpointedSubscription(
    store,
    name,
    listener,
    (events, checkpoint) => store.write(events, checkpoint, written),
    (deliver, resolved) => client.onBatch(descriptor, deliver, resolved),
  );
}

/**
 * `transfers()` on `client`, writing each record to `streamd_transfers`
 * together with the subscription's cursor, as `storeEvents` writes events:
 * the same resume, catch-up save and failure rules, one statement per
 * record. The cursor is saved under `transfers:` and `options.name`, so it
 * never meets an event cursor of the same name; give each filter its own name.
 */
export async function storeTransfers<O extends SubscriptionOptions>(
  client: TransferClient<O>,
  store: PostgresEventStore,
  options: StoreTransfersOptions<NoInfer<O>>,
): Promise<Subscription> {
  const { name, ...listener } = options;
  if (typeof name !== "string" || name === "") throw new StreamdError("storeTransfers needs a name to save its cursor under");
  // One statement per record, since transfers() delivers one at a time.
  return checkpointedSubscription(
    store,
    TRANSFER_CURSOR_PREFIX + name,
    listener,
    (records, checkpoint) => store.writeTransfers(records as StreamdEvent<Transfer>[], checkpoint),
    (deliver, resolved) => client.transfers((record) => deliver([record]), resolved as O),
  );
}

/**
 * `swaps()` on `client`, writing each record to `streamd_swaps` together
 * with the subscription's cursor, as `storeTransfers` writes transfers. The
 * cursor is saved under `swaps:` and `options.name`.
 */
export async function storeSwaps<O extends SubscriptionOptions>(
  client: SwapClient<O>,
  store: PostgresEventStore,
  options: StoreSwapsOptions<NoInfer<O>>,
): Promise<Subscription> {
  const { name, ...listener } = options;
  if (typeof name !== "string" || name === "") throw new StreamdError("storeSwaps needs a name to save its cursor under");
  return checkpointedSubscription(
    store,
    SWAP_CURSOR_PREFIX + name,
    listener,
    (records, checkpoint) => store.writeSwaps(records as StreamdEvent<StoredSwap>[], checkpoint),
    (deliver, resolved) => client.swaps((record) => deliver([record]), resolved as O),
  );
}

/**
 * `sales()` on `client`, writing each record to `streamd_sales` together
 * with the subscription's cursor, as `storeTransfers` writes transfers. The
 * cursor is saved under `sales:` and `options.name`.
 */
export async function storeSales<O extends SubscriptionOptions>(
  client: SaleClient<O>,
  store: PostgresEventStore,
  options: StoreSalesOptions<NoInfer<O>>,
): Promise<Subscription> {
  const { name, ...listener } = options;
  if (typeof name !== "string" || name === "") throw new StreamdError("storeSales needs a name to save its cursor under");
  return checkpointedSubscription(
    store,
    SALE_CURSOR_PREFIX + name,
    listener,
    (records, checkpoint) => store.writeSales(records as StreamdEvent<StoredSale>[], checkpoint),
    (deliver, resolved) => client.sales((record) => deliver([record]), resolved as O),
  );
}

/**
 * One `onBatch` subscription over every event type in `tables`, a generic
 * one in every instantiation, upserting each event into its table together
 * with the subscription's cursor, in one statement, as `storeEvents` writes:
 * the same resume, catch-up save and failure rules. The tables are created
 * before it subscribes. The cursor is saved under `tables:` and `options.name`.
 */
export async function storeTables(
  client: StreamdClient,
  store: PostgresEventStore,
  tables: readonly EventTable[],
  options: StoreEventsOptions,
): Promise<Subscription> {
  const { name, ...listener } = options;
  if (typeof name !== "string" || name === "") throw new StreamdError("storeTables needs a name to save its cursor under");
  const eventType = requireEventTables(tables).map((t) => t.eventType);
  await store.writeTables(tables, []);
  return checkpointedSubscription(
    store,
    TABLE_CURSOR_PREFIX + name,
    listener,
    (events, checkpoint) => store.writeTables(tables, events, checkpoint),
    (deliver, resolved) => client.onBatch({ kind: "module", eventType }, deliver, resolved),
  );
}

/**
 * `client.reduce()` over a `points()` fold, keeping the leaderboard `name` in
 * `streamd_points` with the reduction's cursor under `points:` and `name`.
 * With a saved cursor it resumes from the stored rows, ignoring the history
 * options; otherwise it folds from the given start and, once the backfill is
 * done, writes every row and the cursor in one statement, before `ready`
 * resolves. Each live change then writes the changed rows and the cursor in
 * one statement, in order. A failed write stops the reduction and reaches
 * `onError`; a failed backfill write also rejects `ready`.
 */
export async function storePoints<TEvent extends StreamdEvent>(
  client: StreamdClient,
  store: PostgresEventStore,
  descriptor: EventDescriptor<any, TEvent>,
  fold: PointsFold<TEvent>,
  options: StorePointsOptions<NoInfer<TEvent>>,
): Promise<Reduction<PointsState>> {
  const { name, onChange, ...rest } = options;
  if (typeof name !== "string" || name === "") throw new StreamdError("storePoints needs a name to save its cursor under");
  if ((rest as ReduceOptions).cursor !== undefined) throw new StreamdError("storePoints takes its cursor from the store");
  const checkpoint = POINTS_CURSOR_PREFIX + name;
  const saved = await store.readCursor(checkpoint);
  // What the queued writes leave in the store; undefined until the backfill write is queued.
  let queued: PointsState | undefined = saved === undefined ? undefined : await store.readPoints(name);
  let failed = false;
  let writes = Promise.resolve();
  const enqueue = (state: PointsState) => {
    const before = queued;
    const scores = [...state.values()].filter((score) => before?.get(score.address) !== score);
    const cursor = reduction.cursor;
    queued = state;
    const write = writes.then(async () => {
      if (failed) return;
      try {
        await store.writePoints(name, scores, { name: checkpoint, cursor });
      } catch (err) {
        failed = true;
        reduction.unsubscribe();
        rest.onError?.(err as Error);
        throw err;
      }
    });
    writes = write.catch(() => {});
    return write;
  };
  const reduction: Reduction<PointsState> = client.reduce(descriptor, fold, queued ?? fold.initial, {
    ...rest,
    ...(saved !== undefined && { cursor: saved }),
    onChange: (state, event) => {
      if (failed) return;
      // Before the backfill write is queued, that write covers this change too.
      if (queued !== undefined) void enqueue(state).catch(() => {});
      onChange?.(state, event);
    },
  } as ReduceOptions<PointsState, any, any>);
  const ready = reduction.ready.then(async (value) => {
    if (queued === undefined) await enqueue(reduction.value);
    return value;
  });
  ready.catch(() => {});
  return Object.create(reduction, { ready: { value: ready } });
}
