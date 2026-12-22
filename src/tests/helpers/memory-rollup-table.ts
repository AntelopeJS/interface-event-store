import {
  type EventAggregateRow,
  type EventPartition,
  type EventRollupRequest,
  type EventRollupSchema,
  type EventRollupSelection,
  type EventSelection,
  type EventStreamSchema,
  type EventValue,
  type KeptRollupRow,
  KeptRowsPurged,
  KeptRowsRewritten,
  type StoredEvent,
} from "../../index";
import {
  CountRows,
  IsSelected,
  MergeRows,
  ReadRows,
  RowKey,
} from "./memory-rollups";
import { compare } from "./memory-values";

interface KeptRow {
  tenantId?: string;
  rollup: string;
  row: KeptRollupRow;
}

function rollupNamed(
  { name: stream, rollups = {} }: EventStreamSchema,
  name: string,
): EventRollupSchema {
  if (Object.hasOwn(rollups, name)) return rollups[name];
  throw new Error(`${stream} has no rollup ${name}`);
}

/**
 * The rollups of one stream. It stores only the kept rows, and counts the
 * others from the events it is given, each time it is asked.
 */
export class RollupTable {
  private kept: KeptRow[] = [];

  tenants(): string[] {
    return this.kept.flatMap(({ tenantId }) => tenantId ?? []);
  }

  read(
    schema: EventStreamSchema,
    selection: EventRollupSelection,
    request: EventRollupRequest,
    events: readonly StoredEvent[],
  ): EventAggregateRow[] {
    const rows = [
      ...this.selected(selection).map(({ row }) => row),
      ...this.counted(schema, selection, events),
    ];
    return ReadRows(
      rows.filter((row) => IsSelected(row, selection)),
      rollupNamed(schema, selection.rollup),
      request,
    );
  }

  /** Keeps what the rollups count from `events`, which are about to go. */
  keep(
    schema: EventStreamSchema,
    { stream, tenantId }: EventPartition,
    events: readonly StoredEvent[],
  ): void {
    for (const rollup of Object.keys(schema.rollups ?? {})) {
      const selection = { stream, tenantId, rollup, filter: [] };
      this.kept.push(
        ...this.counted(schema, selection, events).map((row) => ({
          tenantId,
          rollup,
          row,
        })),
      );
    }
  }

  purge(schema: EventStreamSchema, selection: EventSelection): void {
    for (const reached of KeptRowsPurged(schema, selection)) {
      this.purgeKept(reached);
    }
  }

  rewrite(
    schema: EventStreamSchema,
    selection: EventSelection,
    set: Readonly<Record<string, EventValue>>,
  ): void {
    for (const change of KeptRowsRewritten(schema, selection, set)) {
      for (const { row } of this.selected(change.selection)) {
        row.groups = { ...row.groups, ...change.set };
      }
    }
  }

  readKept(
    schema: EventStreamSchema,
    selection: EventRollupSelection,
    limit: number,
  ): KeptRollupRow[] {
    const kept = this.selected(selection).map(({ row }) => row);
    return MergeRows(kept, rollupNamed(schema, selection.rollup))
      .sort((left, right) => compare(left.start, right.start))
      .slice(0, limit);
  }

  writeKept(
    { stream, tenantId }: EventPartition,
    rollup: string,
    rows: readonly KeptRollupRow[],
  ): void {
    const written = new Set(rows.map(RowKey));
    this.drop(
      this.selected({ stream, tenantId, rollup, filter: [] }).filter(
        ({ row }) => written.has(RowKey(row)),
      ),
    );
    this.kept.push(...rows.map((row) => ({ tenantId, rollup, row })));
  }

  purgeKept(selection: EventRollupSelection): void {
    this.drop(this.selected(selection));
  }

  private drop(dropped: readonly KeptRow[]): void {
    const gone = new Set(dropped);
    this.kept = this.kept.filter((kept) => !gone.has(kept));
  }

  private selected(selection: EventRollupSelection): KeptRow[] {
    return this.kept.filter(
      ({ tenantId, rollup, row }) =>
        tenantId === selection.tenantId &&
        rollup === selection.rollup &&
        IsSelected(row, selection),
    );
  }

  /** The rows of the events, but for those a kept row takes the place of. */
  private counted(
    schema: EventStreamSchema,
    { stream, tenantId, rollup }: EventRollupSelection,
    events: readonly StoredEvent[],
  ): KeptRollupRow[] {
    const all = this.selected({ stream, tenantId, rollup, filter: [] });
    const kept = new Set(all.map(({ row }) => RowKey(row)));
    return CountRows(
      events,
      rollupNamed(schema, rollup),
      schema.timeField,
    ).filter((row) => !kept.has(RowKey(row)));
  }
}
