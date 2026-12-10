// The sink: a SQLite database (node:sqlite, in memory). You don't need to change this file.
import { DatabaseSync } from "node:sqlite";

export const SINK_SCHEMA = `
CREATE TABLE account_totals (
  account     TEXT PRIMARY KEY,
  total_cents INTEGER NOT NULL,
  payments    INTEGER NOT NULL
) STRICT;
CREATE TABLE processed_events (
  event_id  TEXT PRIMARY KEY,
  partition INTEGER NOT NULL,
  "offset"  INTEGER NOT NULL
) STRICT;
CREATE TABLE consumer_offsets (
  consumer_group TEXT NOT NULL,
  partition      INTEGER NOT NULL,
  next_offset    INTEGER NOT NULL,
  PRIMARY KEY (consumer_group, partition)
) STRICT;
`;

/** An empty sink in memory. */
export function openSink(): DatabaseSync {
  const db = new DatabaseSync(":memory:");
  db.exec(SINK_SCHEMA);
  return db;
}

/**
 * What the database does when the consumer process dies: work that wasn't committed is gone.
 * Call it after a crash, then start a new Consumer on the same database.
 */
export function simulateRestart(db: DatabaseSync): DatabaseSync {
  if (db.isTransaction) db.exec("ROLLBACK");
  return db;
}

export type Row = Record<string, string | number | null>;

/** Every row of a table as plain objects, ordered by its first column. Handy in tests. */
export function dump(db: DatabaseSync, table: string): Row[] {
  return db
    .prepare(`SELECT * FROM ${table} ORDER BY 1, 2`)
    .all()
    .map((row) => ({ ...row }) as Row);
}
