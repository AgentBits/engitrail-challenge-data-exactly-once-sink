// The consumer: reads the log batch by batch and writes totals and offsets in one transaction.
import type { DatabaseSync } from "node:sqlite";
import { applyPayment } from "./apply.ts";
import type { PartitionedLog } from "./log.ts";
import { readOffset, saveOffset } from "./offsets.ts";
import type { Hooks } from "./types.ts";

export type ConsumerOptions = {
  log: PartitionedLog;
  db: DatabaseSync;
  group: string;
  /** Records per batch (and per transaction). Default 50. */
  batchSize?: number;
  hooks?: Hooks;
};

export type BatchResult = {
  partition: number;
  read: number;
  applied: number;
  duplicates: number;
  /** The committed next offset after this batch. */
  nextOffset: number;
};

export type RunStats = { batches: number; read: number; applied: number; duplicates: number };

export class Consumer {
  constructor(options: ConsumerOptions) {
    void applyPayment;
    void readOffset;
    void saveOffset;
    throw new Error("Consumer isn't built yet");
  }

  /** Reads one batch of a partition from its committed offset and commits it. See the README. */
  consumeBatch(partition: number): BatchResult {
    throw new Error("Consumer.consumeBatch isn't built yet");
  }

  /** Consumes every partition, one batch each per round, until a round reads nothing. */
  run(): RunStats {
    throw new Error("Consumer.run isn't built yet");
  }
}
