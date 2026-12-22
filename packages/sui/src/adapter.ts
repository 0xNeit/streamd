import { bcs } from "@mysten/sui/bcs";
import { fromBase64 as decodeBase64, isValidSuiAddress, isValidTransactionDigest, normalizeStructTag, normalizeSuiAddress, toBase64 } from "@mysten/sui/utils";
import { StreamdError, StreamdNetworkError, requireObjectRequest } from "@streamd/core";
import type {
  AccountEventDescriptor,
  BlockHeights,
  BlockInfo,
  EntryFunctionCall,
  EventAdapter,
  EventDescriptor,
  EventPage,
  FetchOptions,
  ObjectDescriptor,
  ObjectRequest,
  StreamdEvent,
  TransactionEvents,
  TransactionSimulation,
} from "@streamd/core";
import { attachCalls, callsOf, CALL_FIELDS, onlyCall, withCall, type BatchGetTransactions, type CallTransaction } from "./calls.js";
import { toJson, type ProtoValue } from "./json.js";
import { graphqlEffects, graphqlStatesOf, objectChangesOf, objectStatesOf, StateMemo, type ObjectChangeTransaction, type StateLookup, type StateTransaction } from "./objects.js";
import { networks } from "./networks.js";
import { coinType, micros, transfersOf, type BalanceChangeTransaction } from "./transfers.js";
import type { Transfer } from "@streamd/core";

/** The `ListEvents` filter: terms are ORed, the literals inside one are ANDed. */
interface Literal {
  negated: boolean;
  predicate:
    | { oneofKind: "eventType"; eventType: { eventType: string } }
    | { oneofKind: "sender"; sender: { address: string } };
}
interface EventFilter {
  terms: { literals: Literal[] }[];
}

interface SuiEvent {
  eventType?: string;
  packageId?: string;
  module?: string;
  sender?: string;
  json?: ProtoValue;
  checkpoint?: bigint;
  transactionDigest?: string;
  transactionIndex?: bigint;
  eventIndex?: number;
}
interface Frame {
  watermark?: { cursor?: Uint8Array; checkpoint?: bigint };
  end?: { reason?: number };
}
interface ListEventsFrame extends Frame {
  event?: SuiEvent;
}
interface ListTransactionsFrame extends Frame {
  transaction?: BalanceChangeTransaction & ObjectChangeTransaction & ReceivedTransaction;
}
/** The part of a `ListTransactions` transaction that a received walk delivers events from. */
interface ReceivedTransaction extends Position {
  digest?: string;
  timestamp?: { seconds: bigint; nanos: number };
  events?: { events: SuiEvent[] };
  transaction?: CallTransaction;
}
/** An `EventPage` of transfer records. */
export type TransferPage = Omit<EventPage, "events"> & { events: StreamdEvent<Transfer>[] };

/** One transaction that affected an address, as `SuiAdapter.fetchActivity` reads it. */
export interface SuiAccountTransaction {
  version: bigint;
  /** The base58 digest. */
  transactionHash?: string;
  /** In long form. */
  sender?: string;
  /** Microseconds since the Unix epoch. */
  timestamp?: bigint;
  /** The PTB's one `MoveCall`; absent when it has none or several. */
  entryFunction?: EntryFunctionCall;
  /** Every event, in `eventIndex` order. */
  events: StreamdEvent[];
  /** The transfers the address sent or received, paired as `fetchTransfers` pairs them. */
  transfers: StreamdEvent<Transfer>[];
}

/**
 * A page of records, one per transaction that affected an address: `data` is
 * the transaction, `eventIndex` 0 and `type` `0x2::tx_context::TxContext`, as
 * a transaction may have no event to take either from.
 */
export type SuiAccountPage = Omit<EventPage, "events"> & { events: StreamdEvent<SuiAccountTransaction>[] };

const ACTIVITY_TYPE = normalizeStructTag("0x2::tx_context::TxContext");

/** The bounds and paging every `List*` query takes. */
interface QueryBounds {
  startCheckpoint?: bigint;
  endCheckpoint?: bigint;
  options: { limit: number; ordering: number; after?: Uint8Array };
}
interface TransactionLiteral {
  negated: boolean;
  predicate:
    | { oneofKind: "affectedAddress"; affectedAddress: { address: string } }
    | { oneofKind: "affectedObject"; affectedObject: { objectId: string } };
}
interface Position {
  checkpoint?: bigint;
  transactionIndex?: bigint;
}
interface ExecutedTransaction {
  digest?: string;
  checkpoint?: bigint;
  effects?: { status?: { success?: boolean; error?: { description?: string } } } & StateTransaction["effects"];
  objects?: StateTransaction["objects"];
  events?: { events: SuiEvent[] };
  transaction?: CallTransaction;
}
interface CheckpointResponse {
  checkpoint?: {
    sequenceNumber?: bigint;
    transactions?: { digest?: string }[];
    summary?: { totalNetworkTransactions?: bigint; timestamp?: { seconds: bigint; nanos: number } };
  };
}

/** `ExecutedTransaction` under the wider mask `getTransactionDetails` reads. */
type DetailedTransaction = ExecutedTransaction &
  BalanceChangeTransaction & {
    transaction?: CallTransaction & { sender?: string; gasPayment?: { owner?: string; price?: bigint } };
    effects?: { gasUsed?: { nonRefundableStorageFee?: bigint } };
  };

/** A Sui transaction's gas summary, in MIST. */
export interface SuiGasUsage {
  computationCost: bigint;
  storageCost: bigint;
  storageRebate: bigint;
  nonRefundableStorageFee: bigint;
  /** `computationCost + storageCost - storageRebate`: what the gas owner paid, as `transfers()` takes it out. */
  fee: bigint;
  /** MIST per gas unit, from the gas payment. */
  unitPrice?: bigint;
}

/** What `SuiAdapter.getTransactionDetails` reads: the lookup's events, plus the rest of the transaction. */
export type SuiTransactionDetails = TransactionEvents & {
  /** In long form. */
  sender?: string;
  /** The gas payment's owner, in long form, the sender unless sponsored. */
  feePayer?: string;
  /** Microseconds since the Unix epoch. */
  timestamp?: bigint;
  gas?: SuiGasUsage;
  /** The PTB's one `MoveCall`; absent when it has none or several. */
  call?: EntryFunctionCall;
  /** Paired as `fetchTransfers` pairs them. */
  transfers: StreamdEvent<Transfer>[];
};

/** The part of `@mysten/sui`'s `SuiGrpcClient` the adapter uses. */
export interface SuiLedgerClient {
  /** Picks the default `graphqlUrl` when it names a preset in `networks`. */
  network?: string;
  ledgerService: {
    listEvents(
      input: {
        readMask: { paths: string[] };
        filter?: EventFilter;
        startCheckpoint?: bigint;
        endCheckpoint?: bigint;
        options: { limit: number; ordering: number; after?: Uint8Array };
      },
      options?: { abort?: AbortSignal },
    ): { responses: AsyncIterable<ListEventsFrame> };
    getCheckpoint(input: {
      checkpointId: { oneofKind: "sequenceNumber"; sequenceNumber: bigint } | { oneofKind: undefined };
      readMask: { paths: string[] };
    }): PromiseLike<{ response: CheckpointResponse }>;
    getTransaction(input: { digest: string; readMask: { paths: string[] } }): PromiseLike<{ response: { transaction?: ExecutedTransaction } }>;
    getServiceInfo(input: object): PromiseLike<{ response: { checkpointHeight?: bigint; lowestAvailableCheckpoint?: bigint } }>;
    /** Needed only for `entryFunction` on `fetchEvents`' events, which go without it when this is absent. */
    batchGetTransactions?: BatchGetTransactions;
    /** Needed only for `fetchTransfers`, `object` descriptors and received `account` ones. */
    listTransactions?(
      input: QueryBounds & { readMask: { paths: string[] }; filter?: { terms: { literals: TransactionLiteral[] }[] } },
      options?: { abort?: AbortSignal },
    ): { responses: AsyncIterable<ListTransactionsFrame> };
  };
  /** Needed only for `getBalance` and `coinInfo`. */
  stateService?: {
    getBalance(input: { owner: string; coinType: string }): PromiseLike<{ response: { balance?: { balance?: bigint } } }>;
    getCoinInfo(input: { coinType: string }): PromiseLike<{ response: { metadata?: { symbol?: string; decimals?: number } } }>;
  };
  /** Needed only for `simulateTransactionEvents`. */
  transactionExecutionService?: {
    simulateTransaction(input: {
      transaction: { bcs: { value: Uint8Array } };
      readMask: { paths: string[] };
      checks: number;
    }): PromiseLike<{ response: { transaction?: ExecutedTransaction } }>;
  };
}

export interface SuiAdapterOptions {
  /**
   * The Sui GraphQL endpoint `readObjects` reads transactions the fullnode
   * has pruned from. Defaults to the `networks` preset's for the client's
   * `network`; without either, such reads reject. That default is Mysten
   * Labs' public service even when the client reads a private node, so pass
   * this to keep pruned reads elsewhere.
   */
  graphqlUrl?: string;
  /**
   * Whether `fetchEvents` reads each page's transactions through
   * `batchGetTransactions` to attach `entryFunction` (default `true`). Pass
   * `false` to skip the extra round trip when `entryFunction` is not needed.
   */
  entryFunctions?: boolean;
}

/** A transaction to simulate on Sui: the BCS `TransactionData` bytes `await tx.build({ client })` returns. */
export interface SuiTransactionSimulation extends TransactionSimulation {
  transaction: Uint8Array;
}

const ASCENDING = 0;
const ITEM_LIMIT = 1;
const SCAN_LIMIT = 2;
const DEFAULT_LIMIT = 25;
const KEPT_SUMMARIES = 4096;
const EVENT_FIELDS = ["event_type", "package_id", "module", "sender", "json", "checkpoint", "transaction_digest", "transaction_index", "event_index"];
const TRANSACTION_FIELDS = ["digest", "checkpoint", "effects.status", ...["event_type", "package_id", "module", "sender", "json"].map((f) => `events.events.${f}`), ...CALL_FIELDS.map((f) => `transaction.${f}`)];
const DETAIL_FIELDS = [
  ...TRANSACTION_FIELDS, "timestamp", "transaction.sender", "transaction.gas_payment.owner", "transaction.gas_payment.price", "effects.gas_used", "balance_changes",
];
const SIMULATION_FIELDS = TRANSACTION_FIELDS.filter((f) => f !== "digest" && f !== "checkpoint").map((f) => `transaction.${f}`);
const TRANSFER_FIELDS = ["digest", "checkpoint", "transaction_index", "timestamp", "transaction.sender", "transaction.gas_payment.owner", "effects.gas_used", "balance_changes", "events.events.event_type"];
const OBJECT_FIELDS = [
  "digest", "checkpoint", "transaction_index", "timestamp", "transaction.sender", "events.events.event_type",
  "effects.changed_objects", "effects.unchanged_consensus_objects",
  ...["object_id", "version", "object_type", "json"].map((f) => `objects.objects.${f}`),
];
const RECEIVED_FIELDS = ["digest", "checkpoint", "transaction_index", "timestamp", ...["event_type", "package_id", "module", "sender", "json"].map((f) => `events.events.${f}`), ...CALL_FIELDS.map((f) => `transaction.${f}`)];
const ACTIVITY_FIELDS = [...new Set([...RECEIVED_FIELDS, ...TRANSFER_FIELDS])];
const STATE_FIELDS = ["effects.changed_objects", "effects.unchanged_consensus_objects", ...["object_id", "version", "json"].map((f) => `objects.objects.${f}`)];
const CHECKS_ENABLED = 0;
const SUMMARY_FIELDS = ["sequence_number", "summary.total_network_transactions", "summary.timestamp"];

interface Summary {
  /** Transactions on the chain up to and including this checkpoint. */
  total: bigint;
  /** Microseconds since the epoch. */
  timestamp: bigint | undefined;
}

/** A gRPC failure as the poller and queries expect one: a network error, 429 when rate-limited, 410 when pruned. */
export function networkError(err: unknown): never {
  if (err instanceof StreamdError) throw err;
  const code = (err as { code?: unknown } | null)?.code;
  // A checkpoint the node no longer has is pruned history, as a 410 is on the Aptos fullnode.
  const text = err instanceof Error ? err.message : String(err);
  // OUT_OF_RANGE also covers a range above the indexed tip, which a lagging replica can give; only "below" is pruned.
  const below = code === "OUT_OF_RANGE" && /below earliest/i.test(text);
  const status = code === "RESOURCE_EXHAUSTED" ? 429 : code === "NOT_FOUND" || below ? 410 : undefined;
  throw new StreamdNetworkError(`Sui gRPC request failed: ${text}`, status);
}

function eventType(type: unknown): string {
  try {
    return normalizeStructTag(type as string);
  } catch {
    throw new StreamdError(`Not a valid Sui event type: ${String(type)}`);
  }
}

export function suiAddress(value: unknown): string {
  let address: string | undefined;
  try {
    address = normalizeSuiAddress(value as string);
  } catch {
    // Falls through to the refusal below.
  }
  if (address === undefined || !isValidSuiAddress(address)) throw new StreamdError(`Not a valid Sui address: ${String(value)}`);
  return address;
}

/**
 * `descriptor` with its types and address in the long form Sui events carry,
 * so exact matching against delivered events holds; refuses the kinds Sui has
 * no source for, as `fetchEvents` does.
 */
export function suiDescriptor(descriptor: EventDescriptor): EventDescriptor {
  switch (descriptor?.kind) {
    case "module": {
      const types = descriptor.eventType;
      return { ...descriptor, eventType: (Array.isArray(types) ? types.map(eventType) : eventType(types)) as typeof types };
    }
    case "account":
      receivedOf(descriptor);
      return {
        ...descriptor,
        accountAddress: suiAddress(descriptor.accountAddress),
        ...(descriptor.eventTypes !== undefined && { eventTypes: descriptor.eventTypes.map(eventType) }),
      };
    case "object":
      return { ...descriptor, objectId: suiAddress(descriptor.objectId) };
    default:
      filterOf(descriptor);
      return descriptor;
  }
}

function receivedOf({ received }: AccountEventDescriptor): boolean {
  if (received !== undefined && typeof received !== "boolean") throw new StreamdError(`Not a valid received flag (true or false): ${String(received)}`);
  return received === true;
}

function filterOf(descriptor: EventDescriptor): EventFilter {
  const byType = (t: string): Literal => ({ negated: false, predicate: { oneofKind: "eventType", eventType: { eventType: eventType(t) } } });
  switch (descriptor?.kind) {
    case "module": {
      const types = Array.isArray(descriptor.eventType) ? descriptor.eventType : [descriptor.eventType];
      if (types.length === 0) throw new StreamdError("Module descriptor requires at least one eventType");
      return { terms: types.map((t) => ({ literals: [byType(t as string)] })) };
    }
    case "account": {
      const address = suiAddress(descriptor.accountAddress);
      const sender: Literal = { negated: false, predicate: { oneofKind: "sender", sender: { address } } };
      if (descriptor.eventTypes === undefined) return { terms: [{ literals: [sender] }] };
      // An empty list matches nothing, which no filter term can say.
      return { terms: descriptor.eventTypes.map((t) => ({ literals: [sender, byType(t)] })) };
    }
    case "handle":
    case "resource":
      throw new StreamdError(`SuiAdapter cannot serve ${descriptor.kind} descriptors: Sui has no event handles or account resources`);
    default:
      throw new StreamdError(`Unknown descriptor kind: ${String((descriptor as { kind?: unknown })?.kind)}`);
  }
}

/** A Sui transaction digest: base58 of 32 bytes. */
export function requireDigest(value: unknown): string {
  if (typeof value !== "string" || !isValidTransactionDigest(value)) {
    const shown = typeof value === "string" ? JSON.stringify(value.slice(0, 80)) : typeof value;
    throw new StreamdError(`Not a valid Sui transaction digest (base58, 32 bytes): ${shown}`);
  }
  return value;
}

/** Built, unsigned Sui transaction bytes: a BCS `TransactionData`, checked by parsing it. */
export function requireTransactionBytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) {
    try {
      bcs.TransactionData.parse(value);
      return value;
    } catch {
      // Falls through to the refusal below.
    }
  }
  throw new StreamdError("Not built Sui transaction bytes: pass the Uint8Array from `await tx.build({ client })`");
}

function statusOf(found: ExecutedTransaction | undefined, what: string): { success: boolean; vmStatus: string } {
  const status = found?.effects?.status;
  if (status?.success === undefined) throw new StreamdError(`Sui node returned ${what} without its status`);
  return { success: status.success, vmStatus: status.success ? "success" : status.error?.description ?? "failure" };
}

function httpUrl(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  let protocol: string | undefined;
  try {
    protocol = new URL(value as string).protocol;
  } catch {
    // Falls through to the refusal below.
  }
  if (protocol !== "http:" && protocol !== "https:") throw new StreamdError(`Not a valid graphqlUrl (http or https): ${String(value).slice(0, 80)}`);
  return value as string;
}

const pruned = (err: unknown) => err instanceof StreamdNetworkError && err.statusCode === 410;

const fromBase64 = (text: string) => {
  if (!/^[A-Za-z0-9+/]+={0,2}$/.test(text) || text.length % 4 === 1) throw new StreamdError(`Not a cursor this adapter issued: ${text}`);
  try {
    return decodeBase64(text);
  } catch {
    throw new StreamdError(`Not a cursor this adapter issued: ${text}`);
  }
};

/**
 * A cursor is the node's own, plus `.<version>` while the walk has kept no
 * event yet: the node starts at a checkpoint, not a version, so transactions
 * below the walk's `fromVersion` can still follow the cursor and must be
 * dropped on resume too.
 */
function parseCursor(text: string | undefined): { after?: Uint8Array; floor?: bigint } {
  if (text === undefined) return {};
  const [token, floor, extra] = text.split(".");
  if (extra !== undefined || (floor !== undefined && !/^\d+$/.test(floor))) throw new StreamdError(`Not a cursor this adapter issued: ${text}`);
  return { after: fromBase64(token!), ...(floor !== undefined && { floor: BigInt(floor) }) };
}

/**
 * Serves Sui events through the `EventAdapter` contract, over the Sui gRPC
 * `LedgerService` of the `SuiGrpcClient` passed in. A `version` is Sui's
 * global transaction number, the previous checkpoint's running total plus
 * the transaction's index in its checkpoint, so relative starts count
 * transactions as on Aptos. Serves `module` and `account` descriptors,
 * `received` account ones from a `ListTransactions` walk over the
 * transactions affecting the address, and `object` ones from a walk over the
 * transactions that changed the object, each change delivered as
 * `objectChangesOf` shapes it.
 */
export class SuiAdapter implements EventAdapter {
  private readonly ledger: SuiLedgerClient["ledgerService"];
  private readonly executor: SuiLedgerClient["transactionExecutionService"];
  private readonly stateService: SuiLedgerClient["stateService"];
  private readonly summaries = new Map<bigint, Promise<Summary>>();
  /** The checkpoint holding each version placed so far. */
  private readonly places = new Map<bigint, bigint>();
  private readonly states = new StateMemo();
  private readonly graphqlUrl: string | undefined;
  private readonly entryFunctions: boolean;

  constructor(client: SuiLedgerClient, options: SuiAdapterOptions = {}) {
    if (typeof client?.ledgerService?.listEvents !== "function") {
      throw new StreamdError("SuiAdapter needs a SuiGrpcClient from @mysten/sui/grpc");
    }
    if (options?.entryFunctions !== undefined && typeof options.entryFunctions !== "boolean") {
      throw new StreamdError(`Not a valid entryFunctions flag (true or false): ${String(options.entryFunctions)}`);
    }
    const preset = client.network === "mainnet" || client.network === "testnet" || client.network === "devnet" ? networks[client.network] : undefined;
    this.graphqlUrl = httpUrl(options?.graphqlUrl ?? preset?.graphqlUrl);
    this.entryFunctions = options?.entryFunctions ?? true;
    this.ledger = client.ledgerService;
    this.executor = client.transactionExecutionService;
    this.stateService = client.stateService;
  }

  /** The last transaction of the newest checkpoint. */
  async getHeadVersion(): Promise<bigint> {
    return (await this.latest()).total - 1n;
  }

  /**
   * The first transaction the node can still place. The node's reported
   * lowest checkpoint can trail what it has kept, so the oldest readable one
   * is searched for; its own transactions need the one before it, which may
   * be gone, so the answer is then the start of the next.
   */
  async getEarliestVersion(): Promise<bigint> {
    let low = await this.lowest();
    // An archive keeps its reported lowest, so one read spares a bisection over the whole chain.
    let high = (await this.readable(low)) !== undefined ? low : (await this.latest()).sequence;
    while (low < high) {
      const mid = (low + high) / 2n;
      if ((await this.readable(mid)) !== undefined) high = mid;
      else low = mid + 1n;
    }
    try {
      return await this.base(low);
    } catch (err) {
      if (!pruned(err)) throw err;
      return (await this.summary(low)).total;
    }
  }

  /** Checkpoints stand in for blocks: the node's reported lowest and its latest. */
  async getBlockHeights(): Promise<BlockHeights> {
    const [oldest, { sequence }] = await Promise.all([this.lowest(), this.latest()]);
    return { oldest, newest: sequence };
  }

  /**
   * The checkpoint at `height` as a block. One the node has pruned, or whose
   * start needs a pruned predecessor, fails with 410; one not yet produced
   * with 404, since Sui answers both with the same NOT_FOUND.
   */
  async getBlock(_descriptor: EventDescriptor, height: bigint): Promise<BlockInfo> {
    if (typeof height !== "bigint" || height < 0n) throw new StreamdError(`Not a valid checkpoint: ${String(height)}`);
    let own: Summary;
    let firstVersion: bigint;
    try {
      [own, firstVersion] = await Promise.all([this.summary(height), this.base(height)]);
    } catch (err) {
      if (pruned(err) && height > (await this.latest()).sequence) {
        throw new StreamdNetworkError(`Checkpoint ${height} is not yet produced`, 404);
      }
      throw err;
    }
    if (own.timestamp === undefined) throw new StreamdError(`Sui node returned checkpoint ${height} without its timestamp`);
    return { height, firstVersion, lastVersion: own.total - 1n, timestamp: own.timestamp };
  }

  /** The checkpoint's summary, or `undefined` when the node has pruned it. */
  private async readable(checkpoint: bigint): Promise<Summary | undefined> {
    try {
      return await this.summary(checkpoint);
    } catch (err) {
      if (pruned(err)) return undefined;
      throw err;
    }
  }

  async fetchEvents(descriptor: EventDescriptor, options: FetchOptions = {}): Promise<EventPage> {
    if (descriptor?.kind === "object") return this.fetchObjectChanges(descriptor, options);
    const filter = filterOf(descriptor);
    if (descriptor.kind === "account" && descriptor.eventTypes?.length === 0) {
      return { events: [], nextCursor: options.cursor, hasMore: false };
    }
    if (descriptor.kind === "account" && receivedOf(descriptor)) return this.fetchReceived(descriptor, options);
    const origins = new Map<StreamdEvent, SuiEvent>();
    const page = await this.walk<ListEventsFrame>(
      options,
      (bounds) => this.ledger.listEvents({ readMask: { paths: EVENT_FIELDS }, filter, ...bounds }),
      async ({ event: raw }) => {
        if (raw === undefined) return [];
        const event = await this.toEvent(raw);
        origins.set(event, raw);
        return [event];
      },
    );
    const batch = this.entryFunctions ? this.ledger.batchGetTransactions : undefined;
    if (batch !== undefined && page.events.length > 0) {
      try {
        await attachCalls(batch.bind(this.ledger), page.events.map((e) => [e, origins.get(e)!]));
      } catch (err) {
        networkError(err);
      }
    }
    return page;
  }

  /**
   * The transfers each transaction made, from its balance changes, paged as
   * `fetchEvents` pages events, with `limit` counting transactions. Each
   * address's records sum to its change in the transaction, less the gas fee:
   * per coin type, each receiver takes from the earliest sender with outflow
   * left. `eventIndex` is the transaction's event count plus the record's
   * position, so a record never shares an id with an event. `account` is
   * sent to the node as an affected address, then keeps the records naming
   * it; `asset` is a coin type, matched before pairing.
   */
  async fetchTransfers(
    options: FetchOptions = {},
    filter: { account?: string; asset?: string } = {},
  ): Promise<TransferPage> {
    const list = this.listing("fetchTransfers");
    const account = filter.account === undefined ? undefined : suiAddress(filter.account);
    const asset = filter.asset === undefined ? undefined : coinType(filter.asset);
    const affected: TransactionLiteral = { negated: false, predicate: { oneofKind: "affectedAddress", affectedAddress: { address: account! } } };
    const page = await this.walk<ListTransactionsFrame>(
      options,
      (bounds) =>
        list({
          readMask: { paths: TRANSFER_FIELDS },
          ...(account !== undefined && { filter: { terms: [{ literals: [affected] }] } }),
          ...bounds,
        }),
      async ({ transaction }) => {
        if (transaction === undefined) return [];
        const records = transfersOf(transaction, await this.versionOf(transaction), asset);
        return account === undefined ? records : records.filter(({ data }) => data.from === account || data.to === account);
      },
    );
    return page as TransferPage;
  }

  /** Every change to one object, from the transactions the node lists as affecting it. */
  private async fetchObjectChanges(descriptor: ObjectDescriptor, options: FetchOptions): Promise<EventPage> {
    const objectId = suiAddress(descriptor.objectId);
    const list = this.listing("An object descriptor");
    const affected: TransactionLiteral = { negated: false, predicate: { oneofKind: "affectedObject", affectedObject: { objectId } } };
    return this.walk<ListTransactionsFrame>(
      options,
      (bounds) => list({ readMask: { paths: OBJECT_FIELDS }, filter: { terms: [{ literals: [affected] }] }, ...bounds }),
      async ({ transaction }) => {
        if (transaction === undefined) return [];
        if (transaction.digest !== undefined) this.states.remember(transaction.digest, transaction);
        return objectChangesOf(transaction, await this.versionOf(transaction), objectId);
      },
    );
  }

  /**
   * The events of every transaction the node lists as affecting the account,
   * whoever signed it, read with the transaction so its call comes along;
   * `limit` counts transactions.
   */
  private async fetchReceived(descriptor: AccountEventDescriptor, options: FetchOptions): Promise<EventPage> {
    const { accountAddress: address, eventTypes } = suiDescriptor(descriptor) as AccountEventDescriptor;
    const types = eventTypes === undefined ? undefined : new Set(eventTypes);
    const list = this.listing("A received account descriptor");
    const affected: TransactionLiteral = { negated: false, predicate: { oneofKind: "affectedAddress", affectedAddress: { address } } };
    return this.walk<ListTransactionsFrame>(
      options,
      (bounds) => list({ readMask: { paths: RECEIVED_FIELDS }, filter: { terms: [{ literals: [affected] }] }, ...bounds }),
      async ({ transaction }) => {
        if (transaction === undefined) return [];
        const events = this.eventsIn(transaction, await this.versionOf(transaction));
        return types === undefined ? events : events.filter(({ type }) => types.has(type));
      },
    );
  }

  /** Every event of one listed transaction, with its call, digest and time. */
  private eventsIn(transaction: ReceivedTransaction, version: bigint): StreamdEvent[] {
    const calls = callsOf(transaction.transaction);
    return (transaction.events?.events ?? []).map((raw, eventIndex) => {
      const event = withCall(this.shaped(raw, version, eventIndex), calls, raw);
      if (transaction.digest !== undefined) event.transactionHash = transaction.digest;
      if (transaction.timestamp !== undefined) event.timestamp = micros(transaction.timestamp);
      return event;
    });
  }

  /**
   * Every transaction the node lists as affecting `account`, whoever signed
   * it, paged as `fetchEvents` pages events, with `limit` counting
   * transactions. Events, call and balance changes come in the one read, so
   * a transaction with no events is a record too.
   */
  async fetchActivity(options: FetchOptions = {}, account: string): Promise<SuiAccountPage> {
    const address = suiAddress(account);
    const list = this.listing("fetchActivity");
    const affected: TransactionLiteral = { negated: false, predicate: { oneofKind: "affectedAddress", affectedAddress: { address } } };
    const page = await this.walk<ListTransactionsFrame>(
      options,
      (bounds) => list({ readMask: { paths: ACTIVITY_FIELDS }, filter: { terms: [{ literals: [affected] }] }, ...bounds }),
      async ({ transaction }) => {
        if (transaction === undefined) return [];
        const version = await this.versionOf(transaction);
        const { digest, timestamp, transaction: signed } = transaction as BalanceChangeTransaction;
        const call = onlyCall(transaction.transaction);
        const envelope = {
          version,
          ...(digest !== undefined && { transactionHash: digest }),
          ...(timestamp !== undefined && { timestamp: micros(timestamp) }),
          ...(signed?.sender !== undefined && signed.sender !== "" && { sender: normalizeSuiAddress(signed.sender) }),
          ...(call !== undefined && { entryFunction: call }),
        };
        const data: SuiAccountTransaction = {
          ...envelope,
          events: this.eventsIn(transaction as ReceivedTransaction, version),
          transfers: transfersOf(transaction, version).filter((t) => t.data.from === address || t.data.to === address),
        };
        return [{ type: ACTIVITY_TYPE, data, sequenceNumber: 0n, eventIndex: 0, ...envelope }];
      },
    );
    return page as SuiAccountPage;
  }

  private listing(what: string): NonNullable<SuiLedgerClient["ledgerService"]["listTransactions"]> {
    const list = this.ledger.listTransactions;
    if (typeof list !== "function") throw new StreamdError(`${what} needs the SuiGrpcClient's ledgerService.listTransactions`);
    return list.bind(this.ledger);
  }

  private async versionOf({ checkpoint, transactionIndex }: Position): Promise<bigint> {
    if (checkpoint === undefined || transactionIndex === undefined) {
      throw new StreamdError("Sui node returned a transaction without its position");
    }
    return (await this.base(checkpoint)) + transactionIndex;
  }

  /**
   * Each object `request` names as the transaction `at.transactionHash` left
   * it, from that transaction's effects: its contents after the transaction
   * for an object it created or mutated, as read for a consensus object it
   * read without writing, `null` for one it deleted or wrapped. Only objects
   * in the effects have a state at that transaction, so any other id
   * rejects. Read over gRPC while the fullnode keeps the transaction, then
   * over Sui GraphQL, which reaches back to genesis; with no GraphQL
   * endpoint, a pruned transaction fails with 410.
   */
  async readObjects(request: ObjectRequest, at: Pick<StreamdEvent, "version" | "transactionHash">, _descriptor?: EventDescriptor): Promise<unknown[]> {
    const ids = requireObjectRequest(request).objects.map(suiAddress);
    if (at?.transactionHash === undefined) throw new StreamdError("readObjects needs the event's transactionHash, its transaction's digest");
    const digest = requireDigest(at.transactionHash);
    return this.states.read(digest, () => this.loadState(digest), ids);
  }

  private async loadState(digest: string): Promise<StateLookup> {
    let found: ExecutedTransaction | undefined;
    try {
      ({ response: { transaction: found } } = await this.ledger.getTransaction({ digest, readMask: { paths: STATE_FIELDS } }));
    } catch (err) {
      if ((err as { code?: unknown } | null)?.code !== "NOT_FOUND") networkError(err);
      // A 410, so ArchiveFallbackAdapter can send the read to an archive node.
      if (this.graphqlUrl === undefined) {
        throw new StreamdNetworkError(`This Sui node no longer has transaction ${digest}; pass graphqlUrl to SuiAdapter to read it through Sui GraphQL`, 410);
      }
      const effects = await graphqlEffects(this.graphqlUrl, digest);
      return (ids) => structuredClone(graphqlStatesOf(effects, ids, digest));
    }
    if (found === undefined) throw new StreamdError(`Sui node returned no transaction ${digest}`);
    return (ids) => objectStatesOf(found, ids, digest);
  }

  /** `owner`'s total balance of `type`, a coin type, at the node's latest state: Sui reads no balance at a version. */
  async getBalance(owner: string, type: string): Promise<bigint> {
    const state = this.state("getBalance");
    const [address, coin] = [suiAddress(owner), coinType(type)];
    let found: bigint | undefined;
    try {
      found = (await state.getBalance({ owner: address, coinType: coin })).response.balance?.balance;
    } catch (err) {
      networkError(err);
    }
    if (typeof found !== "bigint") throw new StreamdError(`Sui node returned no ${coin} balance for ${address}`);
    return found;
  }

  /** A coin type's symbol and decimals, or `undefined` when the node knows no metadata for it. */
  async coinInfo(type: string): Promise<{ symbol: string; decimals: number } | undefined> {
    const state = this.state("coinInfo");
    const coin = coinType(type);
    let metadata: { symbol?: string; decimals?: number } | undefined;
    try {
      ({ response: { metadata } } = await state.getCoinInfo({ coinType: coin }));
    } catch (err) {
      if ((err as { code?: unknown } | null)?.code === "NOT_FOUND") return undefined;
      networkError(err);
    }
    if (metadata === undefined) return undefined;
    const { symbol, decimals } = metadata;
    if (typeof symbol !== "string" || !Number.isInteger(decimals)) throw new StreamdError(`The metadata of ${coin} is malformed`);
    return { symbol, decimals: decimals! };
  }

  private state(method: string): NonNullable<SuiLedgerClient["stateService"]> {
    if (this.stateService === undefined) throw new StreamdError(`${method} needs the SuiGrpcClient's stateService`);
    return this.stateService;
  }

  /**
   * One page of a `List*` query from `options`: its checkpoint bounds, the
   * frames `open` streams, each turned into events by `toEvents`, and the
   * cursor, `hasMore` and `throughVersion` its watermark gives.
   */
  private async walk<F extends Frame>(
    options: FetchOptions,
    open: (bounds: QueryBounds) => { responses: AsyncIterable<F> },
    toEvents: (frame: F) => Promise<StreamdEvent[]>,
  ): Promise<EventPage> {
    const limit = options.limit ?? DEFAULT_LIMIT;
    if (!Number.isSafeInteger(limit) || limit < 0) throw new StreamdError(`Not a valid limit: ${limit}`);
    const { after, floor: carried } = parseCursor(options.cursor);
    if (limit === 0) return { events: [], nextCursor: options.cursor, hasMore: false };
    const { fromVersion, toVersion } = options;
    const floor = after === undefined ? fromVersion : carried;
    // Without a cursor or a start, a walk starts at the head, as on the Aptos fullnode.
    const startCheckpoint =
      after !== undefined ? undefined : fromVersion !== undefined ? await this.startOf(fromVersion) : (await this.latest()).sequence;
    // The node's end bound is exclusive: stop after the checkpoint holding toVersion.
    const endCheckpoint = toVersion === undefined ? undefined : (await this.checkpointOf(toVersion)) + 1n;

    const frames: F[] = [];
    try {
      const call = open({
        ...(startCheckpoint !== undefined && { startCheckpoint }),
        ...(endCheckpoint !== undefined && { endCheckpoint }),
        options: { limit, ordering: ASCENDING, ...(after !== undefined && { after }) },
      });
      for await (const frame of call.responses) frames.push(frame);
    } catch (err) {
      networkError(err);
    }

    const events: StreamdEvent[] = [];
    let watermark: Frame["watermark"];
    let reason: number | undefined;
    for (const frame of frames) {
      if (frame.watermark?.cursor !== undefined) watermark = frame.watermark;
      if (frame.end?.reason !== undefined) reason = frame.end.reason;
      for (const event of await toEvents(frame)) {
        if (floor !== undefined && event.version < floor) continue;
        if (toVersion !== undefined && event.version > toVersion) continue;
        events.push(event);
      }
    }
    const page: EventPage = {
      events,
      nextCursor:
        watermark?.cursor === undefined
          ? options.cursor
          : `${toBase64(watermark.cursor)}${floor !== undefined && events.length === 0 ? `.${floor}` : ""}`,
      hasMore: reason === ITEM_LIMIT || reason === SCAN_LIMIT,
    };
    if (watermark?.checkpoint !== undefined) {
      const through = (await this.summary(watermark.checkpoint)).total - 1n;
      page.throughVersion = toVersion !== undefined && through > toVersion ? toVersion : through;
    }
    return page;
  }

  /**
   * The transaction's events once it is in a checkpoint, or `undefined` while
   * the node does not know it or has executed it without checkpointing it,
   * since only a checkpoint places its version. `vmStatus` is `"success"`, or
   * the execution error's description on failure. Sui leaves
   * `transaction_index` unset on this lookup, so the transaction's position
   * comes from its checkpoint's digest list.
   */
  async getTransactionEvents(digest: string, _descriptor?: EventDescriptor): Promise<TransactionEvents | undefined> {
    return (await this.lookUp(digest, TRANSACTION_FIELDS))?.found;
  }

  /**
   * `getTransactionEvents` with what `explain` needs besides, from the same
   * one read: the signer, the gas owner, the time, the gas summary, the PTB's
   * one `MoveCall` and the transfer records `fetchTransfers` would build.
   */
  async getTransactionDetails(digest: string): Promise<SuiTransactionDetails | undefined> {
    const looked = await this.lookUp(digest, DETAIL_FIELDS);
    if (looked === undefined) return undefined;
    const { found, raw } = looked;
    const details: SuiTransactionDetails = { ...found, transfers: transfersOf(raw, found.version) };
    const { sender, gasPayment } = raw.transaction ?? {};
    if (sender !== undefined && sender !== "") details.sender = normalizeSuiAddress(sender);
    if (gasPayment?.owner !== undefined && gasPayment.owner !== "") details.feePayer = normalizeSuiAddress(gasPayment.owner);
    if (raw.timestamp !== undefined) details.timestamp = micros(raw.timestamp);
    const gas = raw.effects?.gasUsed;
    if (gas !== undefined) {
      const [computationCost, storageCost, storageRebate] = [gas.computationCost ?? 0n, gas.storageCost ?? 0n, gas.storageRebate ?? 0n];
      details.gas = { computationCost, storageCost, storageRebate, nonRefundableStorageFee: gas.nonRefundableStorageFee ?? 0n, fee: computationCost + storageCost - storageRebate };
      if (gasPayment?.price !== undefined) details.gas.unitPrice = gasPayment.price;
    }
    const call = onlyCall(raw.transaction);
    if (call !== undefined) details.call = call;
    return details;
  }

  private async lookUp(digest: string, paths: string[]): Promise<{ found: TransactionEvents; raw: DetailedTransaction } | undefined> {
    requireDigest(digest);
    let found: DetailedTransaction | undefined;
    try {
      ({ response: { transaction: found } } = await this.ledger.getTransaction({ digest, readMask: { paths } }));
    } catch (err) {
      if ((err as { code?: unknown } | null)?.code === "NOT_FOUND") return undefined;
      networkError(err);
    }
    const checkpoint = found?.checkpoint;
    if (checkpoint === undefined) return undefined;
    const status = statusOf(found, `transaction ${digest}`);
    const transactionIndex = await this.positionIn(checkpoint, digest);
    const calls = callsOf(found!.transaction);
    const events = await Promise.all(
      (found!.events?.events ?? []).map(async (raw, eventIndex) =>
        withCall(await this.toEvent({ ...raw, checkpoint, transactionIndex, eventIndex, transactionDigest: digest }), calls, raw),
      ),
    );
    return { found: { version: (await this.base(checkpoint)) + transactionIndex, ...status, events }, raw: found! };
  }

  /**
   * Simulates the built, unsigned transaction bytes in `simulation`, which
   * needs no signature and commits nothing. A simulated transaction has no
   * checkpoint, so `version` is the next global transaction number, one past
   * the head at the time: the earliest it could commit at. Events carry no
   * `transactionHash` or `timestamp`. `vmStatus` is as `getTransactionEvents`
   * reports it. A request the node refuses, such as a gas coin the sender
   * does not own, fails as a `StreamdNetworkError`.
   */
  async simulateTransactionEvents(simulation: SuiTransactionSimulation, _descriptor?: EventDescriptor): Promise<TransactionEvents> {
    const value = requireTransactionBytes(simulation?.transaction);
    const executor = this.executor;
    if (executor === undefined) {
      throw new StreamdError("simulateTransactionEvents needs the SuiGrpcClient's transactionExecutionService");
    }
    let found: ExecutedTransaction | undefined;
    let next: bigint;
    try {
      [{ response: { transaction: found } }, { total: next }] = await Promise.all([
        executor.simulateTransaction({ transaction: { bcs: { value } }, readMask: { paths: SIMULATION_FIELDS }, checks: CHECKS_ENABLED }),
        this.latest(),
      ]);
    } catch (err) {
      networkError(err);
    }
    const calls = callsOf(found?.transaction);
    const events = (found?.events?.events ?? []).map((raw, eventIndex) => withCall(this.shaped(raw, next, eventIndex), calls, raw));
    return { version: next, ...statusOf(found, "a simulation"), events };
  }

  private async positionIn(checkpoint: bigint, digest: string): Promise<bigint> {
    let response: CheckpointResponse;
    try {
      ({ response } = await this.ledger.getCheckpoint({
        checkpointId: { oneofKind: "sequenceNumber", sequenceNumber: checkpoint },
        readMask: { paths: ["transactions.digest"] },
      }));
    } catch (err) {
      networkError(err);
    }
    const index = (response.checkpoint?.transactions ?? []).findIndex((t) => t.digest === digest);
    if (index < 0) throw new StreamdError(`Sui node placed transaction ${digest} in checkpoint ${checkpoint}, which does not list it`);
    return BigInt(index);
  }

  private async toEvent(raw: SuiEvent): Promise<StreamdEvent> {
    const { checkpoint, transactionIndex, eventIndex, eventType: type } = raw;
    if (checkpoint === undefined || transactionIndex === undefined || eventIndex === undefined || type === undefined) {
      throw new StreamdError("Sui node returned an event without its position or type");
    }
    const [base, own] = await Promise.all([this.base(checkpoint), this.summary(checkpoint)]);
    const event = this.shaped(raw, base + transactionIndex, eventIndex);
    if (raw.transactionDigest !== undefined) event.transactionHash = raw.transactionDigest;
    if (own.timestamp !== undefined) event.timestamp = own.timestamp;
    return event;
  }

  private shaped(raw: SuiEvent, version: bigint, eventIndex: number): StreamdEvent {
    if (raw.eventType === undefined) throw new StreamdError("Sui node returned an event without its type");
    const event: StreamdEvent = { type: eventType(raw.eventType), data: toJson(raw.json), version, sequenceNumber: 0n, eventIndex };
    if (raw.sender !== undefined && raw.sender !== "") event.sender = normalizeSuiAddress(raw.sender);
    return event;
  }

  /** Transactions before `checkpoint`: the version of its first one. */
  private async base(checkpoint: bigint): Promise<bigint> {
    return checkpoint === 0n ? 0n : (await this.summary(checkpoint - 1n)).total;
  }

  /**
   * The checkpoint to start a walk from `version` at. The lowest checkpoint
   * the node keeps cannot place its own versions, which need the one before,
   * so a start that lands there is pruned history.
   */
  private async startOf(version: bigint): Promise<bigint> {
    const checkpoint = await this.checkpointOf(version);
    if (checkpoint > 0n && (await this.readable(checkpoint - 1n)) === undefined) {
      throw new StreamdNetworkError(`Version ${version} is older than this Sui node keeps`, 410);
    }
    return checkpoint;
  }

  /** The earliest checkpoint whose running total passes `version`, found by bisection. */
  private async checkpointOf(version: bigint): Promise<bigint> {
    if (typeof version !== "bigint" || version < 0n) throw new StreamdError(`Not a valid version: ${String(version)}`);
    const known = this.places.get(version);
    if (known !== undefined) return known;
    const lowest = await this.lowest();
    let low = lowest;
    let high = (await this.latest()).sequence;
    if ((await this.summary(high)).total <= version) return high;
    while (low < high) {
      const mid = (low + high) / 2n;
      // A pruned checkpoint lies below every one the node still has.
      const summary = await this.readable(mid);
      if (summary !== undefined && summary.total > version) high = mid;
      else low = mid + 1n;
    }
    // Above the lowest kept checkpoint the answer is the one holding the version, which never
    // changes; the bisection's range moves with the head, so its reads would not repeat.
    if (low > lowest) {
      this.places.set(version, low);
      if (this.places.size > KEPT_SUMMARIES) this.places.delete(this.places.keys().next().value!);
    }
    return low;
  }

  private async lowest(): Promise<bigint> {
    try {
      const { response } = await this.ledger.getServiceInfo({});
      return response.lowestAvailableCheckpoint ?? 0n;
    } catch (err) {
      networkError(err);
    }
  }

  private async latest(): Promise<{ sequence: bigint; total: bigint }> {
    const { sequence, summary } = await this.readCheckpoint({ oneofKind: undefined });
    return { sequence, total: summary.total };
  }

  /** A checkpoint's summary, read once; a failed read is not kept. */
  private summary(checkpoint: bigint): Promise<Summary> {
    let found = this.summaries.get(checkpoint);
    if (found === undefined) {
      found = this.readCheckpoint({ oneofKind: "sequenceNumber", sequenceNumber: checkpoint }).then((c) => c.summary);
      found.catch(() => this.summaries.delete(checkpoint));
      this.summaries.set(checkpoint, found);
      if (this.summaries.size > KEPT_SUMMARIES) this.summaries.delete(this.summaries.keys().next().value!);
    }
    return found;
  }

  private async readCheckpoint(
    checkpointId: { oneofKind: "sequenceNumber"; sequenceNumber: bigint } | { oneofKind: undefined },
  ): Promise<{ sequence: bigint; summary: Summary }> {
    let response: CheckpointResponse;
    try {
      ({ response } = await this.ledger.getCheckpoint({ checkpointId, readMask: { paths: SUMMARY_FIELDS } }));
    } catch (err) {
      networkError(err);
    }
    const sequence = response.checkpoint?.sequenceNumber;
    const total = response.checkpoint?.summary?.totalNetworkTransactions;
    if (sequence === undefined || total === undefined) throw new StreamdError("Sui node returned a checkpoint without its totals");
    const stamp = response.checkpoint?.summary?.timestamp;
    const timestamp = stamp === undefined ? undefined : stamp.seconds * 1_000_000n + BigInt(Math.floor(stamp.nanos / 1000));
    return { sequence, summary: { total, timestamp } };
  }
}
