// The binding (../native), with its errors translated.
import { createRequire } from "node:module";

import type * as Native from "../native.d.ts";
import { BelayError, translate } from "./errors.ts";

export type * from "../native.d.ts";

export const native = createRequire(import.meta.url)("../native.cjs") as typeof Native;

/** One open engine. */
export class Core {
  readonly engine: Native.Engine;
  closed = false;

  constructor(path: string, options: Native.EngineOptions, clock?: Native.ManualClock) {
    this.engine = translated(() => new native.Engine(path, options, clock));
  }

  async call<T>(f: (engine: Native.Engine) => Promise<T>): Promise<T> {
    if (this.closed) throw new BelayError("this App is closed");
    try {
      return await f(this.engine);
    } catch (error) {
      throw translate(error);
    }
  }
}

export function translated<T>(f: () => T): T {
  try {
    return f();
  } catch (error) {
    throw translate(error);
  }
}
