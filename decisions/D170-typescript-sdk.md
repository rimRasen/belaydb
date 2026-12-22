# Decisions D170 onward: the TypeScript SDK (M9) (2026-12-22)

Index and rules: [`DECISIONS.md`](../DECISIONS.md). Contract: `sdk/typescript/API.md`.

**D170. A suspended workflow is left hanging, not unwound.** Python stops a run with a `BaseException` that `except Exception` can't catch. JavaScript has no such thing: every `catch {}` would swallow the suspension, and every `finally` would run a compensation for a run that isn't over. So a step that suspends the run (sleep, retry, wait), or finds the lease lost or the code changed, returns a promise that never settles. The worker races the workflow against an interruption signal of its own and drops the workflow; the garbage collector frees it. Rejected: a special error class with "please rethrow".

**D171. Parallel branches are explicit: `parallel([() => a(), () => b()])`.** A step's position is (branch, index) (D101). Python gives each asyncio task its own branch through a task factory. In Node nothing marks where `Promise.all([a(), b()])` starts a branch, so if `a` and `b` have two steps each, the numbering would depend on which is faster, and a replay could swap results. `parallel` runs each function in its own branch (`AsyncLocalStorage`). Without it only this is allowed: step calls made in the same turn of the event loop, before anything else happens, such as `Promise.all([step1(), step2()])`, whose order is fixed. A step called while an earlier one of the same branch is still running raises an error that names `parallel`. That also refuses some harmless code, but it never guesses.

**D172. Engine calls run on belaydb's own threads, not libuv's.** libuv has four threads for all of Node's file and DNS work. A write waits for fsync, and up to 5 s for another process's lock; four of them would stall the whole app. The binding has a pool of its own and resolves promises from there. More threads also mean larger group commits.

**D173. Leases are renewed by a native thread.** A JavaScript timer doesn't fire while a step computes, so a busy step would lose its lease and run twice. The binding renews the leases of running workflows itself and tells JavaScript when one is lost.

**D174. A transaction step's function is synchronous.** `app.transactionStep("name", (tx, ...args) => ...)`. `tx.execute` blocks the event loop until the writer has answered. So nothing else of this process can get between the statements, and nobody can `await` while all writers wait. A returned promise is an error that undoes the transaction. Only the beginning, which may have to wait for other writers, happens off the loop. It uses a thread made for it, because the engine remembers which thread holds a transaction (D168) and a pool thread would then refuse other work.

**D175. Names are explicit:** `app.step("charge", fn)`. Function names don't survive bundlers and minifiers, and a changed name breaks running workflows.

**D176. Only plain JSON values, checked strictly.** `JSON.stringify` silently turns `NaN` into `null`, a `Map` into `{}` and a `Date` into a string, so the first run and a replay would see different values. Arguments and results may be `null`, booleans, finite numbers, strings, arrays and plain objects; `undefined` counts as `null`, and as an object's property it is left out. Anything else raises a `TypeError` that names the path. Payloads are stored exactly as Python stores them (`{"args": [...], "kwargs": {}}`), so the command line, messages and handles work across both languages. One *run* must stay in one language: fingerprints differ.

**D177. Node 22.13 or newer, ES modules, no runtime dependencies.** Node 20 is out of support. `require()` can load ES modules from 22.12 on. Tests use `node:test`; development needs only `typescript`, `@types/node` and `@napi-rs/cli`. npm gets one package per platform with the binary, picked through `optionalDependencies`, as napi-rs does it. The name `belaydb` is free on npm (2026-12-22).

**D178. `unsafe_code` is `deny`, not `forbid`, in the Node binding.** napi's macros put `#[allow(unsafe_code)]` on the glue that they generate, and `forbid` refuses even that. `deny` still stops `unsafe` of ours. Someone could allow it by hand, so CI also searches the crate's sources for the word. All other crates keep `forbid`. Rejected: a crate outside the workspace, which would lose all shared lints and checks.

**D179. A transaction's beginning and its commit run on threads made for them.** Not on the pool: its threads may all be waiting to write, which they can only do once this very transaction has ended.

**D180. SQL values.** Whole numbers go in as integers, others as floats. An integer from the database beyond 2^53 comes back as a `bigint`, because a number would silently be a different one. Rows are objects by column name, as in `node:sqlite`.

**D181. Times are in milliseconds,** and options say so in their names (`leaseMs`, `timeoutMs`), as is usual in JavaScript. `sleep(60)` copied from Python would sleep 60 ms, so the docs warn about it.

**D182. How misused parallel steps are found (D171).** An operation counts as open until its promise has been settled. If several are open, belaydb settles them one per turn of the event loop. So in `Promise.all([f(), g()])` with two steps in each, the second step of whichever is first is called while the other's first step is still open: it is refused every time, not only when the timing is bad. The run then *fails* with `ParallelStepsError`; an exception could be caught, and which branch gets it depends on timing. Not found: branches that wait for something other than steps between their steps, which workflow code must not do anyway. Then the check of names and arguments (G10) is what is left. Rejected: following each branch through `AsyncLocalStorage.enterWith`, because an ordinary `await helper()` with two steps looks the same.

**D183. `parallel` waits for all its functions, then throws the error of the first in the list.** `Promise.all` throws whichever comes first, and on a replay that may be another one.

**D184. A workflow that returns while steps are running waits for them.** A forgotten `await`, or `Promise.all` that failed early, would otherwise leave a step whose effects happened and which no history knows. Such a step can't crash the process with an unhandled rejection either; its failure is logged.

**D185. `app.close()` stops the App's workers first and waits for them.** Otherwise each program would need the same three lines.

**D186. The npm packages are made by a script of ours, from modules built without cross-compilers.** `release.yml` builds each native module on its own kind of processor: for glibc in a manylinux_2_28 container with the runner's Rust, for musl in Alpine, images pinned by digest. `scripts/pack.mjs` makes eight packages from them and refuses if a platform is missing or a version differs, because a published version can't be completed. Then every package is installed into an empty project on its platform and tested with the oldest and the current Node. Rejected: napi's own cross toolchains and publishing commands, which download more third-party code into a release and are harder to check. Publishing to npm is off until the owner has published the first version by hand and set the variable `NPM_PUBLISH`: npm, like crates.io, accepts a trusted publisher only for a package that exists.
