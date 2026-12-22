// Fingerprints of step arguments (API.md section 3; D121 for Python).
//
// The engine refuses to return a step's recorded outcome for a call with
// another fingerprint (G10). What goes in is part of the database format: a
// change makes runs in flight fail. `VERSION` marks the rules, and a test pins
// the result.
import { createHash, type Hash } from "node:crypto";

import { className, isPlain } from "./json.ts";

const VERSION = "js1:";

/** Undefined if the arguments can't be read: then go without the check. */
export function fingerprint(args: readonly unknown[]): string | undefined {
  // `f(1)` and `f(1, undefined)` are the same call.
  let length = args.length;
  while (length > 0 && args[length - 1] === undefined) length--;
  const hash = createHash("sha256");
  try {
    feed(hash, args.slice(0, length));
  } catch {
    return undefined; // circular, absurdly deep, or a getter that throws
  }
  // 128 bits: against swapped calls, not against an attacker.
  return VERSION + hash.digest("hex").slice(0, 32);
}

// Every item starts with its kind and length, so that no two different values
// give the same bytes. Plain data counts by value, any other object only by
// its class, because neither its content nor its identity is sure to survive
// a restart.
function feed(hash: Hash, value: unknown): void {
  switch (typeof value) {
    case "undefined":
      return void hash.update("n");
    case "boolean":
      return void hash.update(value ? "b1" : "b0");
    case "number":
      return feedText(hash, "f", String(value));
    case "bigint":
      return feedText(hash, "i", String(value));
    case "string":
      return feedText(hash, "s", value);
    case "object":
      break;
    default:
      return feedText(hash, "o", typeof value);
  }
  if (value === null) return void hash.update("n");
  if (Array.isArray(value)) {
    hash.update(`l${value.length}:`);
    for (let i = 0; i < value.length; i++) feed(hash, value[i]);
  } else if (value instanceof Date) {
    feedText(hash, "t", String(value.getTime()));
  } else if (value instanceof Uint8Array) {
    hash.update(`y${value.length}:`).update(value);
  } else if (isPlain(value)) {
    const entries = Object.entries(value).filter(([, item]) => item !== undefined);
    entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    hash.update(`d${entries.length}:`);
    for (const [key, item] of entries) {
      feedText(hash, "k", key);
      feed(hash, item);
    }
  } else {
    feedText(hash, "o", className(value));
  }
}

function feedText(hash: Hash, kind: string, text: string): void {
  // UTF-16, so that broken surrogates don't all become the same character.
  hash.update(`${kind}${text.length}:`).update(text, "utf16le");
}
