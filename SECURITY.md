# Security policy

## Supported versions

The project is pre-alpha and has no releases. Fixes go to `main` only.

## Reporting a vulnerability

**Please do not open a public issue for security problems.**

Report privately through GitHub's security advisories: on the repository
page, open the **Security** tab and choose **Report a vulnerability**. (The
repository is not public yet; this applies once it is.)

Please include what you found, how to reproduce it, and what an attacker
could do with it. We will acknowledge the report, keep you informed, and
credit you in the advisory unless you prefer otherwise. This is a volunteer
project, so we cannot promise fixed response times.

## Things to know about your data

- **The database file may hold secrets.** Workflow inputs, outputs and step
  results (API responses, user data, tokens returned by services) are stored
  in the SQLite file and its `-wal` file as you passed them. Treat the
  database and its `-wal` and `-shm` files like any other file containing
  credentials: keep them out of version control, backups you do not control,
  bug reports and logs.
- On Unix the engine creates the database file with owner-only permissions
  (`0600`). On Windows the file gets the permissions of the folder it is in.
- The engine does not encrypt the file. If you need encryption at rest, use
  operating-system disk encryption (SQLCipher support may be documented
  later).
- The engine has no telemetry and makes no network calls, and it does not log
  payloads.
- When you attach a database file to a bug report, assume its whole contents
  will be read. Prefer a minimal reproduction instead.
