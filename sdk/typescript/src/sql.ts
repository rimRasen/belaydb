// Values that go to and come from the user's own SQL (API.md section 10, D180).
import type { Rows } from "./native.ts";

export type SqlValue = null | boolean | number | bigint | string | Uint8Array;
/** For `?`: a list. For `:name`, `@name`, `$name`: an object, without the sign. */
export type SqlParams = readonly SqlValue[] | { readonly [name: string]: SqlValue };

/** What a column can hold. A whole number beyond 2^53 is a bigint. */
export type SqlCell = null | number | bigint | string | Buffer;

export interface SqlResult {
  /** One object per row, by column name. */
  readonly rows: { [column: string]: SqlCell }[];
  readonly columns: string[];
  /** Rows inserted, updated or deleted. */
  readonly changes: number;
  readonly lastInsertRowid: number | bigint | null;
}

export function bindings(params: SqlParams): { values: SqlValue[]; names?: string[] } {
  if (params === null || typeof params !== "object") {
    throw new TypeError("SQL parameters must be an array or an object");
  }
  if (Array.isArray(params)) {
    return { values: params.map((value, i) => sqlValue(value, `parameter ${i + 1}`)) };
  }
  const entries = Object.entries(params as { [name: string]: SqlValue });
  return {
    names: entries.map(([name]) => name),
    values: entries.map(([name, value]) => sqlValue(value, `parameter ${name}`)),
  };
}

function sqlValue(value: unknown, what: string): SqlValue {
  const fine =
    value === null ||
    ["boolean", "number", "bigint", "string"].includes(typeof value) ||
    value instanceof Uint8Array;
  if (!fine) {
    const got = value === undefined ? "undefined (use null)" : `a ${typeof value}`;
    throw new TypeError(
      `${what} is ${got}: SQL takes null, booleans, numbers, bigints, strings and Uint8Array`,
    );
  }
  if (Number.isNaN(value)) throw new TypeError(`${what} is NaN, which SQLite would store as null`);
  return value as SqlValue;
}

export function sqlResult(raw: Rows): SqlResult {
  const { columns } = raw;
  return {
    columns,
    rows: raw.rows.map((row) => Object.fromEntries(columns.map((c, i) => [c, row[i] as SqlCell]))),
    changes: raw.changed,
    lastInsertRowid: raw.lastInsertRowid,
  };
}
