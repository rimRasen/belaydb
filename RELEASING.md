# Releasing belaydb

A release puts the same version in these places:

- **PyPI**, where `pip` gets Python packages: `belaydb`.
- **npm** (not set up yet, see [below](#npm)), where Node programs get packages: `belaydb`, and one package for each platform.
- **crates.io**, where `cargo` gets Rust packages ("crates"): `belaydb-storage`, `belaydb-core` and `belaydb` (the command line).

You push a **tag** (a permanent name for one commit) such as `v0.1.0`. GitHub then runs [`release.yml`](.github/workflows/release.yml), which builds and tests everything, waits for your approval, and publishes.

There is no password or token to store. With **trusted publishing**, PyPI and crates.io check that an upload really comes from this repository's `release.yml`, and hand it a key that expires within minutes. There is one exception: crates.io can't do this for the first version of a new crate, so you publish 0.1.0 there by hand ([below](#the-first-release-010)).

## One-time setup

Do steps 1 to 3 before the first release. Trusted publishing on crates.io comes later, because it needs the crates to exist.

### 1. GitHub environments

An **environment** is a named gate that a job must pass. These two make every upload wait for your click.

In the repository: Settings → Environments → New environment. Create `pypi` and `crates-io`, spelled exactly like that, and in each:

- Tick **Required reviewers** and add `rimRasen`. Leave "Prevent self-review" off, or you can't approve your own release.
- Under **Deployment branches and tags** choose "Selected branches and tags", and add a rule of type **tag** with the pattern `v*`.
- Save.

Don't skip this: if an environment is missing, GitHub creates it without any protection, and the upload starts without asking you.

### 2. PyPI

1. Create an account on <https://pypi.org>, confirm the email address and turn on two-factor login.
2. Open <https://pypi.org/manage/account/publishing/> ("Publishing" in the sidebar of your *account*). Under GitHub, add a **pending publisher**, which is a trusted publisher for a project that doesn't exist yet:

| Field | Value |
|---|---|
| PyPI project name | `belaydb` |
| Owner | `rimRasen` |
| Repository name | `belaydb` |
| Workflow name | `release.yml` |
| Environment name | `pypi` |

The first upload creates the project and turns this into a normal publisher. Until then the name is **not reserved**: if somebody else registers `belaydb` first, the pending publisher stops working.

### 3. crates.io account

Log in to <https://crates.io> with GitHub, then add and confirm your email address in Account Settings. Publishing is refused without it.

### 4. Documentation site (optional, any time)

Settings → Pages → Build and deployment → Source: **GitHub Actions**. Then Actions → Docs → Run workflow, on `main`. Until you do this, the book is only built, not published.

## The first release (0.1.0)

1. Do steps 1 to 3 of [Every release](#every-release): version, changelog, dry run. Note the commit the dry run used. The dry run also reports that the three crates "must be published by hand", which is expected here.

2. On crates.io, go to Account Settings → API Tokens → New Token. A **token** is a password for programs. Name: `first publish`. Expiration: 7 days. Scopes: only `publish-new`. Crates: `belaydb*`. Keep the page open; the token is shown only once.

3. In PowerShell, make a fresh copy of exactly that commit and check it. Nothing is uploaded yet:

   ```powershell
   git clone https://github.com/rimRasen/belaydb.git C:\belaydb-release
   cd C:\belaydb-release
   git checkout <commit of the dry run>
   Remove-Item Env:CC -ErrorAction SilentlyContinue
   cargo publish --dry-run --locked -p belaydb-storage -p belaydb-core -p belaydb
   ```

4. Publish. **This can't be undone.** Run the first line exactly as it is, and only *then* copy the token and paste it at the prompt: the text in quotes is just the label, and copying a command afterwards would replace the token in the clipboard. The token stays in this window's memory and is not written to a file or to the command history:

   ```powershell
   $secure = Read-Host "crates.io token" -AsSecureString
   $env:CARGO_REGISTRY_TOKEN = [System.Net.NetworkCredential]::new("", $secure).Password
   cargo publish --locked -p belaydb-storage -p belaydb-core -p belaydb
   Remove-Item Env:CARGO_REGISTRY_TOKEN
   ```

   Cargo uploads them in the right order. If it stops halfway, run the `cargo publish` line again with only the crates that are still missing.

5. On crates.io, **revoke** the token (Account Settings → API Tokens).

6. Set up trusted publishing for later releases. For **each** of the three crates, open its page → Settings → Trusted Publishing → Add:

   | Field | Value |
   |---|---|
   | Publisher | GitHub |
   | Repository owner | `rimRasen` |
   | Repository name | `belaydb` |
   | Workflow filename | `release.yml` |
   | Environment name | `crates-io` |

   Then tick "Require trusted publishing for all new versions", so that a stolen token can't publish.

7. Continue with step 4 of [Every release](#every-release), tagging **the same commit**. The workflow sees that the crates are already there, skips them, and publishes to PyPI.

## npm

Until this is done, a release leaves npm out; everything else works as before. The files are still built and tested in every release and dry run.

1. Create an account on <https://www.npmjs.com> and turn on two-factor login.
2. Create the GitHub environment `npm`, protected like the [other two](#1-github-environments).
3. The first version has to be published by hand. After a release went through, open its run, download the artifact `npm` and unpack it into an empty folder. There, in PowerShell:

   ```powershell
   npm login
   Get-ChildItem belaydb-[a-z]*.tgz | ForEach-Object { npm publish $_.FullName --access public }
   npm publish (Get-ChildItem belaydb-[0-9]*.tgz).FullName --access public
   npm logout
   ```

   The seven packages for the platforms come first, because `belaydb` needs them. **This can't be undone**, like on the other sites.
4. For **each** of the eight packages: npmjs.com → the package → Settings → Trusted publishing → GitHub Actions. Organization or user `rimRasen`, repository `belaydb`, workflow filename `release.yml`, environment name `npm`. Then, under Publishing access, disallow tokens.
5. In the GitHub repository: Settings → Secrets and variables → Actions → Variables → New: `NPM_PUBLISH` = `true`. From now on `npm` is a third box to tick when you approve a release.

## Every release

1. On `main`, set the new version in the root `Cargo.toml`: `version` under `[workspace.package]`, and the `version` of each `belaydb` crate under `[workspace.dependencies]`. Run `cargo check --workspace`, which updates `Cargo.lock`. The Python package takes its version from there. For the TypeScript package run `npm version 0.2.0 --no-git-tag-version` in `sdk/typescript`; a dry run fails if the two differ.
   Also add an upgrade test with a file that the *previous* published version wrote, like `sdk/python/tests/test_upgrade_v0_2_0.py`.
2. Add a section `## [0.2.0] - 2027-01-31` to `CHANGELOG.md`. It becomes the text of the GitHub release. Commit, push, and wait until all checks on that commit are green.
3. **Dry run:** Actions → Release → Run workflow, on `main`. It does everything except publishing. Continue only if every job is green (the publishing jobs show as skipped). Also start Actions → Nightly → Run workflow, if the nightly tests have not run on this code yet.
4. Tag that commit and push the tag:

   ```sh
   git tag v0.2.0 <commit>
   git push origin v0.2.0
   ```

5. Actions → Release → the new run. When the tests have passed, it asks for approval: Review deployments, tick `pypi` and `crates-io`, Approve and deploy. **This is the last point at which you can stop.**
6. Check the result in a new folder: `pip install belaydb==0.2.0` in a fresh virtual environment, and `cargo install belaydb --version 0.2.0`.

## What can't be undone

- **A version number is used up once it is uploaded**, on both sites. You can't replace the files, not even after deleting them. A mistake is fixed by releasing the next version.
- **Published code stays public.** Yanking doesn't remove it. If a password or key was in it, change that password or key at once.
- Don't move or reuse a tag after something was published from it.

## When something goes wrong

**The run fails before you approve.** Nothing was published by the workflow. Delete the tag (`git push origin :refs/tags/v0.2.0`, then `git tag -d v0.2.0`), fix the problem on `main`, and start again at step 3 with the same version. For 0.1.0, where the crates are already out by hand, use 0.1.1 if the fix changes the crates.

**One of the publishing jobs fails.** Open the run → Re-run jobs → Re-run failed jobs. This is safe: files and crates that are already published are skipped. If PyPI or crates.io says that no matching publisher was found, compare the fields above letter by letter, correct them there, and re-run.

**A published version is broken.** Release a fixed version (0.2.1), and **yank** the broken one. A yanked version is no longer chosen for new installs, but projects that ask for exactly this version still get it, so nothing that works today breaks.

- PyPI: <https://pypi.org/manage/project/belaydb/releases/> → Options → Yank, and give a reason.
- crates.io: the page of the crate → Versions → Yank. Do this for each affected crate, with `belaydb` first, then `belaydb-core`, then `belaydb-storage`.

Don't delete a release to fix it. Deleting breaks everybody who uses it, and doesn't free the version number.

## Maintenance

- Don't rename `release.yml` or the two environments without changing them on PyPI and crates.io too.
- The actions in `release.yml` are pinned to exact commits. To update one, replace both the commit and the version in the comment.
- The macOS builds use GitHub's macOS 15 machines, which GitHub switches off by 29 November 2027. Change `macos-15` and `macos-15-intel` before then. The Intel ones also build the packages for Apple chips (D210).
