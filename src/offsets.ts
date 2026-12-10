// The consumer's committed position in each partition, kept in the sink's consumer_offsets table.
import type { DatabaseSync } from "node:sqlite";

/** The next offset to read for (group, partition): 0 if nothing has been committed yet. */
export function readOffset(db: DatabaseSync, group: string, partition: number): number {
  throw new Error("readOffset isn't built yet");
}

/**
 * Saves the next offset to read for (group, partition). An offset never moves back: a smaller one
 * than the saved one throws a RangeError. Doesn't begin or commit a transaction itself.
 */
export function saveOffset(
  db: DatabaseSync,
  group: string,
  partition: number,
  nextOffset: number,
): void {
  throw new Error("saveOffset isn't built yet");
}
