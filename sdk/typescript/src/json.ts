// What may be stored: plain JSON values, checked (API.md section 3, D176).

/** `value` as JSON. Throws a TypeError that names the place of anything that
 * JSON would change or lose. `undefined` becomes null; as a property it is
 * left out. */
export function toJson(value: unknown, what: string): string {
  check(value, what, []);
  return JSON.stringify(value === undefined ? null : value);
}

function check(value: unknown, path: string, above: object[]): void {
  switch (typeof value) {
    case "string":
    case "boolean":
    case "undefined":
      return;
    case "number":
      if (Number.isFinite(value)) return;
      throw refuse(path, String(value));
    case "object":
      break;
    default:
      throw refuse(path, `a ${typeof value}`);
  }
  if (value === null) return;
  if (above.includes(value)) throw refuse(path, "a reference to an object that contains it");
  above.push(value);
  if (Array.isArray(value)) {
    // By index: `forEach` would skip holes, which are fine, but also be slower.
    for (let i = 0; i < value.length; i++) check(value[i], `${path}[${i}]`, above);
  } else {
    if (!isPlain(value)) throw refuse(path, `a ${className(value)}`);
    for (const [key, item] of Object.entries(value)) check(item, `${path}.${key}`, above);
  }
  above.pop();
}

export function isPlain(value: object): boolean {
  const proto: unknown = Object.getPrototypeOf(value);
  // The second case: a plain object of another realm, such as a `vm` context.
  return proto === null || Object.getPrototypeOf(proto) === null;
}

export function className(value: object): string {
  const name: unknown = value.constructor?.name;
  return typeof name === "string" && name ? name : "object";
}

function refuse(path: string, got: string): TypeError {
  return new TypeError(
    `${path} is ${got}: only null, booleans, finite numbers, strings, arrays and plain objects can be stored`,
  );
}
