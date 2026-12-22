# Decisions: the backup command

Index: [`DECISIONS.md`](../DECISIONS.md).

**D206. `belaydb backup DB TO`, made with `VACUUM INTO` (2026-12-22, replaces the script of D204).** The guide asked people to save a Python script, which was no help to TypeScript users, didn't sync the copy to disk, and overwrote whatever had the target's name. The command is `belaydb_storage::backup`, so both SDKs ship it.
- The copy is written under another name, checked, synced, then renamed, so a good older copy is never replaced by half a new one. Nobody can test the sync here; the rest is tested, with ten planted bugs.
- An existing target is refused. `--replace` allows only a belaydb database without a `-wal` or `-journal` next to it. That catches swapped arguments while the application runs, not after a clean stop. Rejected: comparing which of the two is newer, because pruning can make the live database look older.
- It doesn't go through `Store::open`: that refuses older schema versions, and a copy is wanted most just before an upgrade. It changes nothing in the source, not even its log.
- The check of the copy opens it read-write. SQLite's `integrity_check` leaves out CHECK constraints on a read-only connection; found because a planted bug was not caught.
- Rejected for now: `app.backup()` in the SDKs (nobody asked; the command works while workers run) and keeping several copies (a date in the name does it).
