import type { Entry } from "./topics.js";

interface Statement {
  run(...params: (string | number | null)[]): unknown;
  get(...params: (string | number | null)[]): unknown;
  all(...params: (string | number | null)[]): unknown[];
}

/** What the gateway needs of SQLite; `bun:sqlite` and `node:sqlite` databases both fit. */
export interface HistoryDatabase {
  exec(sql: string): unknown;
  prepare(sql: string): Statement;
}

export interface HistoryOptions {
  db: HistoryDatabase;
  /**
   * Names the chain and node the topics read, since a cursor means nothing to
   * another. Topics saved under one name are never reopened under another.
   */
  source: string;
  /** Events held per topic (default: 100000). */
  keep?: number;
  /** How often, in ms, every running topic's position is saved (default: 10000). */
  saveInterval?: number;
  /** How long, in ms, after its last save a topic can be reopened where it was (default: one hour). */
  maxAge?: number;
}

export interface SavedTopic {
  epoch: string;
  /** The last event's number. */
  seq: number;
  cursor: string;
  /** Lines of the events saved after `cursor` was: the walk reads them again. */
  repeats: string[];
}

const SWEEP_ROWS = 10_000;

const SCHEMA = `
CREATE TABLE IF NOT EXISTS streamd_topics (
  key TEXT PRIMARY KEY,
  epoch TEXT NOT NULL,
  cursor TEXT,
  cursor_seq INTEGER NOT NULL,
  saved_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS streamd_topic_events (
  key TEXT NOT NULL,
  seq INTEGER NOT NULL,
  line TEXT NOT NULL,
  PRIMARY KEY (key, seq)
) WITHOUT ROWID;
`;

/** The topics' events and cursors in SQLite, behind `Topics`. One gateway per file. */
export class TopicHistory {
  private readonly db: HistoryDatabase;
  private readonly source: string;
  private readonly keep: number;
  private readonly maxAge: number;
  readonly saveInterval: number;

  constructor({ db, source, keep = 100_000, maxAge = 3_600_000, saveInterval = 10_000 }: HistoryOptions) {
    this.db = db;
    this.source = source;
    this.keep = keep;
    this.maxAge = maxAge;
    this.saveInterval = saveInterval;
    db.exec(SCHEMA);
  }

  private key(topic: string): string {
    return `${this.source}\n${topic}`;
  }

  /**
   * Deletes rows of topics too old to reopen and not in `running`, at most
   * `SWEEP_ROWS` events, since SQLite blocks every stream meanwhile.
   */
  sweep(running: Iterable<string>): void {
    const kept = new Set([...running].map((topic) => this.key(topic)));
    const expired = this.db.prepare("SELECT key FROM streamd_topics WHERE saved_at < ?").all(Date.now() - this.maxAge) as { key: string }[];
    if (expired.every((row) => kept.has(row.key))) return;
    this.write(() => {
      let left = SWEEP_ROWS;
      for (const { key } of expired) {
        if (left <= 0) return;
        if (kept.has(key)) continue;
        const { changes } = this.db
          .prepare("DELETE FROM streamd_topic_events WHERE key = ? AND seq < (SELECT MIN(seq) FROM streamd_topic_events WHERE key = ?) + ?")
          .run(key, key, left) as { changes: number | bigint };
        left -= Number(changes);
        this.db.prepare("DELETE FROM streamd_topics WHERE key = ? AND NOT EXISTS (SELECT 1 FROM streamd_topic_events WHERE key = ?)").run(key, key);
      }
    });
  }

  /** The topic as last saved, or `undefined`, forgetting it, when it cannot be reopened. */
  load(topic: string): SavedTopic | undefined {
    const key = this.key(topic);
    const row = this.db.prepare("SELECT epoch, cursor, cursor_seq, saved_at FROM streamd_topics WHERE key = ?").get(key) as
      | { epoch: string; cursor: string | null; cursor_seq: number; saved_at: number }
      | null
      | undefined;
    if (row === null || row === undefined) return undefined;
    // Without a cursor it stopped before its first position was known, so its next event's number cannot be.
    if (row.cursor === null || row.saved_at < Date.now() - this.maxAge) {
      this.forget(topic);
      return undefined;
    }
    const last = this.db.prepare("SELECT MAX(seq) AS seq FROM streamd_topic_events WHERE key = ?").get(key) as { seq: number | null };
    return {
      epoch: row.epoch,
      seq: Math.max(last.seq ?? 0, row.cursor_seq),
      cursor: row.cursor,
      repeats: this.read(topic, row.cursor_seq, -1).map((entry) => entry.line),
    };
  }

  /** Saves `entries`, all or nothing. */
  append(topic: string, epoch: string, entries: readonly Entry[]): void {
    const key = this.key(topic);
    this.write(() => {
      this.db
        .prepare("INSERT INTO streamd_topics (key, epoch, cursor, cursor_seq, saved_at) VALUES (?, ?, NULL, 0, ?) ON CONFLICT (key) DO UPDATE SET saved_at = excluded.saved_at")
        .run(key, epoch, Date.now());
      // Plain inserts: another gateway on this file fails here rather than renumbering its events.
      const insert = this.db.prepare("INSERT INTO streamd_topic_events (key, seq, line) VALUES (?, ?, ?)");
      for (const { seq, line } of entries) insert.run(key, seq, line);
    });
  }

  /**
   * Saves the walk's position, which covers every event up to `seq`, and drops
   * those past `keep`: never one after it, which must be known when read again.
   */
  checkpoint(topic: string, epoch: string, cursor: string, seq: number): void {
    this.db
      .prepare(
        `INSERT INTO streamd_topics (key, epoch, cursor, cursor_seq, saved_at) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (key) DO UPDATE SET epoch = excluded.epoch, cursor = excluded.cursor, cursor_seq = excluded.cursor_seq, saved_at = excluded.saved_at`,
      )
      .run(this.key(topic), epoch, cursor, seq, Date.now());
    this.db.prepare("DELETE FROM streamd_topic_events WHERE key = ? AND seq <= ?").run(this.key(topic), seq - this.keep);
  }

  /** Every event numbered above the result is held; `seq` when none is. */
  floor(topic: string, seq: number): number {
    const row = this.db.prepare("SELECT MIN(seq) AS seq FROM streamd_topic_events WHERE key = ?").get(this.key(topic)) as { seq: number | null };
    return row.seq === null ? seq : row.seq - 1;
  }

  /** At most `limit` entries after `seq`, in order; all of them when it is -1. */
  read(topic: string, seq: number, limit: number): Entry[] {
    return this.db
      .prepare("SELECT seq, line FROM streamd_topic_events WHERE key = ? AND seq > ? ORDER BY seq LIMIT ?")
      .all(this.key(topic), seq, limit) as Entry[];
  }

  forget(topic: string): void {
    const key = this.key(topic);
    this.write(() => {
      this.db.prepare("DELETE FROM streamd_topic_events WHERE key = ?").run(key);
      this.db.prepare("DELETE FROM streamd_topics WHERE key = ?").run(key);
    });
  }

  private write(work: () => void): void {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      work();
      this.db.exec("COMMIT");
    } catch (err) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // SQLite may already have rolled back; the write's error is the one to report.
      }
      throw err;
    }
  }
}
