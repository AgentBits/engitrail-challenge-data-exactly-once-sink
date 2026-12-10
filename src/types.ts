// The shapes the consumer works with. You don't need to change this file.

/** A payment event. id is unique per payment; a producer retry can send the same id again. */
export type Payment = { id: string; account: string; amountCents: number };

/** A record in the log: the event, where it is (partition) and its position there (offset). */
export type LogRecord = { partition: number; offset: number; event: Payment };

/** The three points where the consumer calls its hooks, in this order, for every batch. */
export type CrashPoint = "before-write" | "after-write" | "after-commit";

/** What the hooks are told about the batch in progress. */
export type BatchInfo = {
  partition: number;
  /** 1 for this consumer's first non-empty batch, then 2, 3, ... */
  batch: number;
  records: LogRecord[];
};

/** Called at each crash point. Tests use it to inject crashes; it may throw. */
export type Hooks = { at(point: CrashPoint, info: BatchInfo): void };
