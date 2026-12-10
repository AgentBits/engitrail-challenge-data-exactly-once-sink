// An in-memory partitioned log, like one Kafka topic. You don't need to change this file.
import type { LogRecord, Payment } from "./types.ts";

export class PartitionedLog {
  readonly partitions: number;
  readonly #records: LogRecord[][];
  /** Every read, in order, so tests can see what was read. */
  readonly reads: { partition: number; from: number; count: number }[] = [];

  constructor(partitions: number) {
    if (!Number.isSafeInteger(partitions) || partitions < 1)
      throw new RangeError("partitions must be a positive integer");
    this.partitions = partitions;
    this.#records = Array.from({ length: partitions }, () => []);
  }

  /** Appends an event to a partition and returns its offset (0, 1, 2, ... per partition). */
  append(partition: number, event: Payment): number {
    const records = this.#records[this.#check(partition)];
    records.push({ partition, offset: records.length, event: { ...event } });
    return records.length - 1;
  }

  /** Up to max records of a partition, starting at offset from. */
  read(partition: number, from: number, max: number): LogRecord[] {
    const out = this.#records[this.#check(partition)]
      .slice(from, from + max)
      .map((r) => ({ ...r, event: { ...r.event } }));
    this.reads.push({ partition, from, count: out.length });
    return out;
  }

  /** The offset the next appended record will get: the number of records in the partition. */
  endOffset(partition: number): number {
    return this.#records[this.#check(partition)].length;
  }

  #check(partition: number): number {
    if (!Number.isSafeInteger(partition) || partition < 0 || partition >= this.partitions)
      throw new RangeError(`no partition ${partition}`);
    return partition;
  }
}

/** The partition for an account: a stable hash, so one account always lands in one partition. */
export function partitionFor(account: string, partitions: number): number {
  let h = 0;
  for (const ch of account) h = (h * 31 + ch.charCodeAt(0)) >>> 0;
  return h % partitions;
}
