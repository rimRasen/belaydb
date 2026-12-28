# Correctness report

Version 1, numbers of 2026-12-23, for the code after 0.2.0 (database format 11). G18 was
added later and isn't in those numbers.

belaydb makes [18 promises](guarantees.md). This report says for each one how it
was tested, what the tests found, and what nobody has shown yet.

**In short:** the current tests find no broken promise. That is not a proof. The
tests have missed serious bugs before, two of them until after 0.1.0 was
published, and nobody outside the project has reviewed the code or the tests.

## Each guarantee and its evidence

"Kill" means that a real process was killed at a random moment. "Power cut" means
that every write that was not fsynced was then thrown away, on Linux. The names
are tests in the repository; a test checks that this table is complete and that
they exist.

| | Promise | Strongest evidence | Not shown |
|---|---|---|---|
| G1 | A started run survives | Kills and power cuts: `g1_g3_g5_g7_g9_g13_g17_acknowledged_calls_survive_power_loss`; also at every point of opening a file: `g1_g3_a_power_cut_at_any_point_of_opening_loses_nothing` | Power cuts on macOS and Windows; disks that lie about fsync |
| G2 | One run per ID | Four connections race for the same 100 IDs: `g2_only_one_of_several_racing_starts_wins` | |
| G3 | A saved step never runs again | Kills and power cuts, as G1; the simulator: `g3_g6_g7_g8_g10_hold_across_seeds` | As G1 |
| G4 | An unsaved step may run again, with the same key | Kills of Python workers: `test_g3_g4_g5_crash_recovery_real_processes` | That the service you call honours the key |
| G5 | A transaction step and its result are saved together | Kills and power cuts, as G1; `g5_sql_and_checkpoint_commit_together` | Not in the simulators |
| G6 | One owner at a time | Both simulators, with workers that keep a lost lease: `g6_g8_g9_g12_g13_g14_g17_g18_match_the_reference` | Two real processes that fight for one run |
| G7 | One final state | The simulator, as G3; kills and power cuts, as G1 | |
| G8 | Nobody wakes early | Both simulators; kills of sleeping runs: `test_g8_sleeps_survive_kills` | Power cuts during a sleep; how *late* a run wakes |
| G9 | A message is taken once | Kills and power cuts, as G1; the second simulator, as G6 | |
| G10 | Changed code is noticed | The simulator, as G3; `g10_divergence_is_detected` | Two calls that look alike and swap places are *not* noticed |
| G11 | Unsafe setups are refused | `g11_unc_paths_are_refused`, `g11_synchronous_normal_warns`, `g11_a_new_file_of_the_same_name_is_noticed` | A disk that lies about fsync is not detected; network mounts are known only by the signs we look for |
| G12 | Queue limits hold | The second simulator, as G6; `g12_max_running_holds_across_workers` | Kills of real processes |
| G13 | A child starts once | Kills and power cuts, as G1; `g13_child_and_checkpoint_are_one` | |
| G14 | Only what may go is deleted | The second simulator, as G6; `g14_families_go_together` | A kill or power cut during a deletion |
| G15 | A run keeps its code | Random programs through two changes: `g15_random_runs_keep_their_code_through_two_changes` | One kill test only; power cuts |
| G16 | One run per planned time | Random schedules against simple arithmetic: `g16_random_schedules_match_simple_arithmetic`; kills: `test_g16_killed_again_and_again` | Power cuts |
| G17 | A new round starts once | Kills and power cuts, as G1; the second simulator, as G6; `g17_a_new_round_has_the_new_input_and_no_history` | |
| G18 | "Not yet" is no failure, and no look comes early | The second simulator, as G6; kills: `test_g18_steps_that_say_not_yet_survive_kills` | Power cuts |

"Not shown" doesn't mean that we expect a problem. Most of these calls are saved
by the same code as G1, in one SQLite transaction. But that is an argument, not a
test.

## How much was tried

| What | Amount | Broken promises |
|---|---|---|
| Processes killed | 4,500 kills, 764,268 confirmed calls checked | 0 |
| First simulator | 60,000 random worlds, 28 million calls, 661,916 crashes | 0 |
| Second simulator | 60,000 random worlds, 221,327 children, 334,861 messages taken, 373,197 runs deleted | 0 |
| Random call sequences against the reference model | 25,600 sequences | 0 |
| Damaged files | 40,000 files, no panic and no hang | 0 |
| Programs with changed code (G15) | 50,000 random programs | 0 |
| Schedules (G16) | 3,000 random schedules | 0 |
| Power cuts, 0.2.0 ([run 51134125152](https://github.com/rimRasen/belaydb/actions/runs/51134125152)) | 100 cuts, 25,074 confirmed calls checked | 0 |
| Power cuts while opening, 0.3.0 and later ([run 52280810254](https://github.com/rimRasen/belaydb/actions/runs/52280810254)) | 467 cuts: every write and fsync of creating or upgrading a file | 0 |
| Torn writes, 0.3.0 and later (same run) | 1,643 while opening, 56 during work | 0 |

All rows but the last three are one nightly run of 2026-12-23 ([run 51303884882](https://github.com/rimRasen/belaydb/actions/runs/51303884882)),
on the code after 0.2.0. Such a run starts every night, with other seeds. Transaction
steps are in the kills and the power cuts, but not in the simulators.

**Can these tests fail?** With `synchronous=NORMAL`, which is known to lose data in a
power cut, the same test lost calls in 28 of 30 cuts. And we planted well over a
hundred bugs in the engine, the SDKs and the tests' own models, one at a time. Most were
caught at once. Nearly all of the others showed that a test was too weak, and it was
improved until it caught them; a few turned out to change nothing.

## Bugs found

**In published versions.** All are fixed in 0.2.0.

| Bug in 0.1.0 | Effect | How it was found |
|---|---|---|
| Python's `sqlite3` opens the same file in the same process (Linux, macOS) | **Lost calls, damaged files** | By chance: a new test read the file that way |
| `sys.exit()` in a workflow | The run started again without end | While building transaction steps |
| Several processes create one new database | Some fail with an error | A test with several processes, made for the first bug |
| `app.close()` | The file stayed open for a while | On Windows: the file could not be deleted |
| Sleeps in parallel branches | Ran one after the other: too slow, never too short | A test of the upgrade |

On macOS, the first one is only noticed, not prevented. It is forbidden there and on
Linux ([assumption A7](guarantees.md)).

**Before publishing.** The five most serious:

- Parallel branches could get each other's saved results. All 162 Python tests
  passed; a code review found it.
- A step that took longer than its lease could start again for ever. Also found by
  that review.
- A run could miss a message that arrived while it went to sleep.
- A run could go to sleep just as one of its parallel branches had finished, and then
  react only after the sleep, or never. The last check before 0.2.0 found it, by chance.
- After a retry, an old run could have switched to new code and paid a second time.

**What we learned from them:** a test only finds what its author thought of. The
simulators test the engine, and the two worst bugs before 0.1.0 were in the
Python part above it.

## What is not covered at all

- **An independent review.** Code and tests come from the same authors, so a wrong
  idea can be in both.
- **Use over months** by other people, on other people's machines.
- **Real power cuts.** They are simulated, on Linux only. Torn writes are simulated
  too, but only simple ones: one write or one sequence per cut.
- **Bugs in SQLite,** in the operating system or in the disk. We rely on them.
- **Undetected damage.** SQLite has no checksums: a flipped bit inside a saved result
  can come back as another value.
- **A formal proof.** There is no model of the protocol in TLA+ or a similar language.

## Details

- [Crashes and power loss](correctness-durability.md): also damaged files, backups, a
  second SQLite
- [The engine](correctness-engine.md): simulators, reference models, changed code, schedules
- [The Python SDK](correctness-sdks.md)

The TypeScript SDK uses the same engine. It has 66 tests of its own, among them one
that kills workers (`crash.test.ts`), but has had fewer random tests than Python.

## Try to break it

```
cargo test --workspace
SIM_SEEDS=1000 SIM_FIRST_SEED=1 cargo test --release -p belaydb-sim -- --nocapture
CRASHTEST_ITERATIONS=300 cargo test -p belaydb-crashtest --test crash_loop -- --nocapture
```

Pick a first seed that nobody has used. If a test fails, it prints the seed: please
[open an issue](https://github.com/rimRasen/belaydb/issues) with it. A broken promise is
the most useful thing you can report.
