//! Operator command line: look at the runs in a database, cancel them, and
//! retry failed ones. Works while workers are using the file.
//!
//! Rules (DECISIONS D115, D116):
//! - It never creates or upgrades a database. A mistyped path is an error.
//! - Inputs, results and error messages may hold secrets, and terminal output
//!   gets pasted into tickets. They are shown only with `--payloads`.
//! - Stored text can hold terminal escape sequences, so control characters
//!   are always printed escaped.

mod text;

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use belaydb_core::{
    CANCELLED_ENCODING, CHILD_CONFLICT_ENCODING, CHILD_ENCODING, Clock, Engine, EngineConfig,
    EngineError, EngineResult, NOT_FOUND_ENCODING, Outcome, Payload, PruneFilter, QueueInfo,
    RECOVERY_LIMIT_ENCODING, RunDetails, RunFilter, RunState, SEND_ENCODING, SLEEP_ENCODING,
    ScheduleInfo, SystemClock, TIMEOUT_ENCODING, UNDELIVERABLE_ENCODING, WorkflowId, WorkflowInfo,
};
use belaydb_storage::{Store, StoreConfig, backup};
use clap::builder::{PossibleValuesParser, TypedValueParser};
use clap::{Parser, Subcommand};
use serde_json::{Value, json};

use crate::text::{printable, table, utc};

/// The command did what was asked.
pub const EXIT_OK: u8 = 0;
/// It could not: no such run, wrong state, unreadable database.
pub const EXIT_FAILED: u8 = 1;
/// The command line itself was wrong.
pub const EXIT_USAGE: u8 = 2;

/// Inspect and operate the workflow runs in a belaydb database.
#[derive(Debug, Parser)]
#[command(name = "belaydb", version)]
struct Cli {
    /// Print JSON instead of text
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// List runs, newest first
    List {
        /// Database file
        db: PathBuf,
        /// Only runs in this state
        #[arg(long, value_parser = state_parser())]
        state: Option<RunState>,
        /// Only runs of this workflow
        #[arg(long)]
        name: Option<String>,
        /// At most this many
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Show one run and the history of its steps
    Show {
        /// Database file
        db: PathBuf,
        /// Run ID
        id: String,
        /// Also show inputs, results and errors. They may hold secrets
        #[arg(long)]
        payloads: bool,
    },
    /// Count runs by workflow and state
    Stats {
        /// Database file
        db: PathBuf,
    },
    /// Show the queues, their limits and how full they are
    Queues {
        /// Database file
        db: PathBuf,
    },
    /// Show the schedules, their next and their last planned time
    Schedules {
        /// Database file
        db: PathBuf,
    },
    /// Remove schedules. Runs that they started stay
    Unschedule {
        /// Database file
        db: PathBuf,
        /// Names of the schedules
        #[arg(required = true)]
        names: Vec<String>,
    },
    /// Cancel runs that have not finished, and their children
    Cancel {
        /// Database file
        db: PathBuf,
        /// Run IDs
        #[arg(required = true)]
        ids: Vec<String>,
    },
    /// Put failed runs back in the queue. Finished steps are not repeated
    Retry {
        /// Database file
        db: PathBuf,
        /// Run IDs
        #[arg(required_unless_present = "all", conflicts_with = "all")]
        ids: Vec<String>,
        /// Every run that is failed now
        #[arg(long)]
        all: bool,
        /// With --all: only runs of this workflow
        #[arg(long, requires = "all", conflicts_with = "ids")]
        name: Option<String>,
    },
    /// Save a complete copy of the database. Workers can go on meanwhile
    Backup {
        /// Database file
        db: PathBuf,
        /// New file for the copy
        to: PathBuf,
        /// If there is a copy already, replace it once the new one is complete
        #[arg(long)]
        replace: bool,
    },
    /// Delete runs that finished long ago. This can't be undone
    Prune {
        /// Database file
        db: PathBuf,
        /// Only runs that finished at least this long ago, such as 30d, 12h,
        /// 15m or 90s
        #[arg(long, value_name = "TIME", value_parser = duration)]
        older_than: Duration,
        /// Also failed runs. They can't be retried afterwards
        #[arg(long)]
        failed: bool,
        /// Only count them, delete nothing
        #[arg(long)]
        dry_run: bool,
    },
}

fn state_parser() -> impl TypedValueParser<Value = RunState> {
    PossibleValuesParser::new(RunState::ALL.map(RunState::as_str)).try_map(|s| {
        RunState::ALL
            .into_iter()
            .find(|state| state.as_str() == s)
            .ok_or("unknown state")
    })
}

/// A whole number and its unit. Without a unit it is refused: whoever thinks
/// in days must not delete what is some seconds old.
fn duration(text: &str) -> Result<Duration, String> {
    let split = text.len() - text.chars().next_back().map_or(0, char::len_utf8);
    let (number, unit) = text.split_at(split);
    let unit = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 60 * 60,
        "d" => 24 * 60 * 60,
        _ => return Err("a number and a unit are needed: s, m, h or d, as in 30d".into()),
    };
    let number: u64 = number
        .parse()
        .map_err(|_| "it must start with a whole number, as in 30d")?;
    let seconds = number.checked_mul(unit).ok_or("too long")?;
    Ok(Duration::from_secs(seconds))
}

enum Failure {
    Engine(EngineError),
    Output(io::Error),
}

impl From<EngineError> for Failure {
    fn from(e: EngineError) -> Self {
        Failure::Engine(e)
    }
}

impl From<io::Error> for Failure {
    fn from(e: io::Error) -> Self {
        Failure::Output(e)
    }
}

/// Run the command on the process's own output, with the system clock.
/// `args` starts with the program name. Returns the exit code.
pub fn main(args: impl IntoIterator<Item = OsString>) -> u8 {
    let clock = Arc::new(SystemClock::new());
    run(args, clock, &mut io::stdout().lock(), &mut io::stderr())
}

/// Run one command line. `args` starts with the program name. Returns the
/// exit code: [`EXIT_OK`], [`EXIT_FAILED`] or [`EXIT_USAGE`].
pub fn run(
    args: impl IntoIterator<Item = OsString>,
    clock: Arc<dyn Clock>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> u8 {
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(e) => {
            // `--help` and `--version` arrive here too. If even this message
            // can't be written, the exit code still tells.
            if e.use_stderr() {
                let _ = write!(err, "{e}");
                return EXIT_USAGE;
            }
            let _ = write!(out, "{e}");
            return EXIT_OK;
        }
    };
    let result = execute(&cli, clock, out, err).and_then(|code| {
        out.flush()?;
        Ok(code)
    });
    match result {
        Ok(code) => code,
        // The reader has seen enough, as in `belaydb list app.db | head`.
        Err(Failure::Output(e)) if e.kind() == io::ErrorKind::BrokenPipe => EXIT_OK,
        Err(Failure::Output(e)) => {
            let _ = writeln!(err, "error: cannot write the output: {e}");
            EXIT_FAILED
        }
        Err(Failure::Engine(e)) => {
            let _ = writeln!(err, "error: {}", printable(&e.to_string()));
            EXIT_FAILED
        }
    }
}

fn open(db: &Path, clock: Arc<dyn Clock>) -> EngineResult<Engine> {
    let mut config = StoreConfig::new(db);
    config.must_exist = true;
    let store = Arc::new(Store::open(config)?);
    Ok(Engine::new(store, clock, EngineConfig::default()))
}

fn execute(
    cli: &Cli,
    clock: Arc<dyn Clock>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<u8, Failure> {
    match &cli.command {
        Command::List {
            db,
            state,
            name,
            limit,
        } => {
            // One more than asked for, to know whether there are more.
            let mut runs = open(db, clock)?.list_runs(&RunFilter {
                state: *state,
                name: name.clone(),
                limit: limit.saturating_add(1),
            })?;
            let more = runs.len() > *limit;
            runs.truncate(*limit);
            if cli.json {
                write_json(out, &runs.iter().map(run_json).collect())?;
            } else {
                write_list(out, &runs)?;
            }
            if more {
                writeln!(err, "only the newest {limit} are shown; see --limit")?;
            }
        }
        Command::Show { db, id, payloads } => {
            let id = WorkflowId::new(id.as_str())?;
            let run = open(db, clock)?
                .inspect(&id)?
                .ok_or(EngineError::NotFound(id))?;
            if cli.json {
                write_json(out, &details_json(&run, *payloads))?;
            } else {
                write_details(out, &run, *payloads)?;
                if !payloads {
                    writeln!(err, "contents are hidden; --payloads shows them")?;
                }
            }
        }
        Command::Stats { db } => {
            let counts = open(db, clock)?.count_runs()?;
            if cli.json {
                let rows = counts
                    .iter()
                    .map(|(name, state, n)| json!({"name": name, "state": state.as_str(), "runs": n}))
                    .collect();
                write_json(out, &rows)?;
            } else {
                let rows = counts
                    .iter()
                    .map(|(name, state, n)| vec![name.clone(), state.to_string(), n.to_string()]);
                table(out, &["WORKFLOW", "STATE", "RUNS"], rows.collect())?;
            }
        }
        Command::Queues { db } => {
            let queues = open(db, clock)?.queues()?;
            if cli.json {
                write_json(out, &queues.iter().map(queue_json).collect())?;
            } else {
                write_queues(out, &queues)?;
            }
        }
        Command::Schedules { db } => {
            let schedules = open(db, clock)?.schedules()?;
            if cli.json {
                write_json(out, &schedules.iter().map(schedule_json).collect())?;
            } else {
                write_schedules(out, &schedules)?;
            }
        }
        Command::Unschedule { db, names } => {
            let engine = open(db, clock)?;
            let remove = |name: &String| match engine.remove_schedule(name) {
                Ok(false) => Err(EngineError::InvalidArgument(format!(
                    "there is no schedule {name:?}"
                ))),
                other => other.map(drop),
            };
            let results = names.iter().map(|n| (n.clone(), remove(n))).collect();
            return report(cli.json, "removed", results, out, err);
        }
        Command::Cancel { db, ids } => {
            let engine = open(db, clock)?;
            let results = each(ids, |id| engine.cancel(id));
            return report(cli.json, "cancelled", results, out, err);
        }
        Command::Retry { db, ids, all, name } => {
            let engine = open(db, clock)?;
            let results = if *all {
                let failed = engine.run_ids(&RunFilter {
                    state: Some(RunState::Failed),
                    name: name.clone(),
                    limit: usize::MAX,
                })?;
                failed
                    .into_iter()
                    .map(|id| (id.to_string(), engine.retry_failed(&id)))
                    // Somebody else retried it in the meantime.
                    .filter(|(_, r)| !matches!(r, Err(EngineError::NotFailed { .. })))
                    .collect()
            } else {
                each(ids, |id| engine.retry_failed(id))
            };
            return report(cli.json, "queued again:", results, out, err);
        }
        Command::Backup { db, to, replace } => {
            let bytes = backup(db, to, *replace).map_err(EngineError::from)?;
            if cli.json {
                let to = to.to_string_lossy();
                write_json(out, &json!({"backup": to, "bytes": bytes}))?;
            } else {
                let to = printable(&to.to_string_lossy()).to_string();
                writeln!(out, "saved {to} ({bytes} bytes)")?;
            }
        }
        Command::Prune {
            db,
            older_than,
            failed,
            dry_run,
        } => {
            let engine = open(db, clock)?;
            let filter = PruneFilter {
                older_than: *older_than,
                failed: *failed,
            };
            let runs = if *dry_run {
                engine.prunable(&filter)?
            } else {
                engine.prune_all(&filter)?
            };
            if cli.json {
                write_json(out, &json!({"runs": runs, "deleted": !dry_run}))?;
            } else {
                let what = if *dry_run { "would delete" } else { "deleted" };
                let s = if runs == 1 { "" } else { "s" };
                writeln!(out, "{what} {runs} run{s}")?;
            }
        }
    }
    Ok(EXIT_OK)
}

type Results = Vec<(String, EngineResult<()>)>;

/// Do something to each run. One that fails doesn't stop the others.
fn each(ids: &[String], act: impl Fn(&WorkflowId) -> EngineResult<()>) -> Results {
    ids.iter()
        .map(|id| {
            (
                id.clone(),
                WorkflowId::new(id.as_str()).and_then(|w| act(&w)),
            )
        })
        .collect()
}

fn report(
    as_json: bool,
    done: &str,
    results: Results,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<u8, Failure> {
    let failed = results.iter().any(|(_, r)| r.is_err());
    if as_json {
        let rows = results
            .iter()
            .map(|(id, r)| match r {
                Ok(()) => json!({"id": id, "ok": true}),
                Err(e) => json!({"id": id, "ok": false, "error": e.to_string()}),
            })
            .collect();
        write_json(out, &rows)?;
    } else {
        for (id, r) in &results {
            match r {
                Ok(()) => writeln!(out, "{done} {}", printable(id))?,
                Err(e) => writeln!(err, "error: {}", printable(&e.to_string()))?,
            }
        }
        if results.is_empty() {
            writeln!(err, "no failed runs")?;
        }
    }
    Ok(if failed { EXIT_FAILED } else { EXIT_OK })
}

// ------------------------------------------------------------------- text

fn write_list(out: &mut dyn Write, runs: &[WorkflowInfo]) -> io::Result<()> {
    let rows = runs.iter().map(|run| {
        vec![
            run.id.to_string(),
            run.name.clone(),
            run.state.to_string(),
            utc(run.created_at_ms),
            situation(run),
        ]
    });
    let header = ["RUN", "WORKFLOW", "STATE", "CREATED", ""];
    table(out, &header, rows.collect())
}

fn write_schedules(out: &mut dyn Write, schedules: &[ScheduleInfo]) -> io::Result<()> {
    if schedules.is_empty() {
        return writeln!(out, "no schedules");
    }
    let rows = schedules.iter().map(|s| {
        vec![
            s.name.clone(),
            s.workflow.clone(),
            s.cron.clone(),
            s.timezone.clone(),
            s.queue.clone().unwrap_or_default(),
            utc(s.next_at_ms),
            s.last_at_ms.map(utc).unwrap_or_default(),
        ]
    });
    let header = [
        "SCHEDULE", "WORKFLOW", "CRON", "ZONE", "QUEUE", "NEXT", "LAST",
    ];
    table(out, &header, rows.collect())
}

fn schedule_json(s: &ScheduleInfo) -> Value {
    json!({
        "name": s.name,
        "workflow": s.workflow,
        "cron": s.cron,
        "timezone": s.timezone,
        "queue": s.queue,
        "max_delay_ms": s.max_delay.map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
        "next_at_ms": s.next_at_ms,
        "last_at_ms": s.last_at_ms,
    })
}

fn write_queues(out: &mut dyn Write, queues: &[QueueInfo]) -> io::Result<()> {
    let rows = queues.iter().map(|q| {
        let max = q.limits.max_running;
        let rate = q.limits.rate.as_ref();
        vec![
            q.name.clone(),
            q.running.to_string(),
            max.map_or_else(|| "-".to_owned(), |n| n.to_string()),
            q.not_started.to_string(),
            rate.map_or_else(
                || "-".to_owned(),
                |r| format!("{} per {:?}", r.limit, r.period),
            ),
        ]
    });
    let header = ["QUEUE", "RUNNING", "AT MOST", "NOT STARTED", "STARTS"];
    table(out, &header, rows.collect())
}

/// What a run is waiting for or held by, if anything.
fn situation(run: &WorkflowInfo) -> String {
    match (run.state, run.wake_at_ms, &run.lease_owner) {
        (RunState::Sleeping, Some(at), _) => format!("until {}", utc(at)),
        (RunState::Waiting, Some(at), _) => format!("at most until {}", utc(at)),
        (RunState::Running, _, Some(owner)) => format!("on {owner}"),
        (RunState::Ready, ..) if run.recoveries > 0 => {
            format!("lost its worker {} times in a row", run.recoveries)
        }
        _ => String::new(),
    }
}

fn write_details(out: &mut dyn Write, run: &RunDetails, payloads: bool) -> io::Result<()> {
    let info = &run.info;
    let state = format!("{} {}", info.state, situation(info));
    let mut fields = vec![
        ("run", info.id.to_string()),
        ("workflow", info.name.clone()),
        ("state", state.trim_end().to_owned()),
        ("created", utc(info.created_at_ms)),
        ("updated", utc(info.updated_at_ms)),
        ("claims", info.attempt.to_string()),
    ];
    if info.round > 1 {
        fields.push(("round", info.round.to_string()));
    }
    if let Some(queue) = &info.queue {
        fields.push(("queue", queue.clone()));
    }
    if let Some(parent) = &info.parent_id {
        fields.push(("parent", parent.to_string()));
    }
    for (topic, n) in &run.unread {
        fields.push(("unread", format!("{n} of topic {topic}")));
    }
    if let Some(input) = &run.input {
        fields.push(("input", payload_text(input, payloads)));
    }
    match &info.outcome {
        Some(Outcome::Ok(p)) => fields.push(("result", payload_text(p, payloads))),
        Some(Outcome::Err(p)) => fields.push(("error", payload_text(p, payloads))),
        None => {}
    }
    for (label, value) in fields {
        writeln!(out, "{label:<9} {}", printable(&value))?;
    }

    let done = run.steps.iter().map(|s| {
        let (state, payload) = match &s.outcome {
            Outcome::Ok(p) => ("ok", p),
            Outcome::Err(p) => ("failed", p),
        };
        vec![
            s.pos.to_string(),
            s.name.clone(),
            state.to_owned(),
            s.attempts.to_string(),
            utc(s.finished_at_ms),
            payload_text(payload, payloads),
        ]
    });
    let retrying = run.retrying.iter().map(|s| {
        vec![
            s.pos.to_string(),
            s.name.clone(),
            "retrying".to_owned(),
            s.failures.to_string(),
            utc(s.failed_at_ms),
            payload_text(&s.last_error, payloads),
        ]
    });
    let waiting = run.waiting.iter().map(|s| {
        let (state, until) = match s.not_yet {
            Some(_) => ("not yet", "again at"),
            None if s.is_sleep => ("sleeping", "until"),
            None => ("waiting", "at most until"),
        };
        let until = s.deadline_ms.map(|at| format!("{until} {}", utc(at)));
        vec![
            s.pos.to_string(),
            s.name.clone(),
            state.to_owned(),
            s.not_yet.map_or(String::new(), |n| n.attempts.to_string()),
            // When it began to say so; its last look is not known.
            s.not_yet
                .map_or(String::new(), |n| format!("since {}", utc(n.since_ms))),
            until.unwrap_or_default(),
        ]
    });
    for (pos, name) in &run.patches {
        writeln!(out, "patched   {name} (before step {pos})")?;
    }
    let rows: Vec<_> = done.chain(retrying).chain(waiting).collect();
    if rows.is_empty() {
        return writeln!(out, "\nno steps recorded");
    }
    writeln!(out)?;
    let header = ["STEP", "NAME", "RESULT", "TRIES", "AT", "CONTENT"];
    table(out, &header, rows)
}

/// Encodings that only the engine writes.
const ENGINE_MADE: [&str; 9] = [
    SLEEP_ENCODING,
    RECOVERY_LIMIT_ENCODING,
    SEND_ENCODING,
    UNDELIVERABLE_ENCODING,
    TIMEOUT_ENCODING,
    CHILD_ENCODING,
    CHILD_CONFLICT_ENCODING,
    CANCELLED_ENCODING,
    NOT_FOUND_ENCODING,
];

/// Payloads that the engine wrote itself hold no user data and are always
/// explained. Of the others, only size and encoding unless `show`.
fn payload_text(p: &Payload, show: bool) -> String {
    let text = std::str::from_utf8(&p.bytes);
    match (p.encoding.as_str(), text) {
        (SLEEP_ENCODING, Ok(t)) if t.parse::<u64>().is_ok() => {
            format!("slept until {}", utc(t.parse().unwrap_or(0)))
        }
        (RECOVERY_LIMIT_ENCODING, Ok(n)) if n.parse::<u64>().is_ok() => {
            format!("given up: it lost its worker {n} times in a row")
        }
        (SEND_ENCODING, Ok("sent")) => "sent".to_owned(),
        (SEND_ENCODING, Ok(_)) => "not sent again: its key was known".to_owned(),
        (UNDELIVERABLE_ENCODING, Ok("not_found")) => "not sent: no such run".to_owned(),
        (UNDELIVERABLE_ENCODING, Ok(status)) => format!("not sent: the run is {status}"),
        (TIMEOUT_ENCODING, Ok(t)) if t.parse::<u64>().is_ok() => {
            format!("nothing until {}", utc(t.parse().unwrap_or(0)))
        }
        (CHILD_ENCODING, Ok(id)) => format!("run {id}"),
        (CHILD_CONFLICT_ENCODING, Ok(id)) => {
            format!("run {id} is another workflow or has other input")
        }
        (CANCELLED_ENCODING, Ok(id)) => format!("run {id} was cancelled"),
        (NOT_FOUND_ENCODING, Ok(id)) => format!("no run {id}"),
        (_, Ok(t)) if show => t.to_owned(),
        (encoding, Err(_)) if show => format!("{encoding}, hex {}", text::hex(&p.bytes)),
        (encoding, _) => format!("{} bytes, {encoding}", p.bytes.len()),
    }
}

// ------------------------------------------------------------------- JSON

fn write_json(out: &mut dyn Write, value: &Value) -> io::Result<()> {
    writeln!(out, "{}", text::json_printable(&format!("{value:#}")))
}

fn run_json(run: &WorkflowInfo) -> Value {
    json!({
        "id": run.id.as_str(),
        "name": run.name,
        "state": run.state.as_str(),
        "attempt": run.attempt,
        "round": run.round,
        "recoveries": run.recoveries,
        "created_at_ms": run.created_at_ms,
        "updated_at_ms": run.updated_at_ms,
        "wake_at_ms": run.wake_at_ms,
        "lease_owner": run.lease_owner,
        "lease_expires_at_ms": run.lease_expires_at_ms,
        "queue": run.queue,
        "parent_id": run.parent_id.as_ref().map(WorkflowId::as_str),
    })
}

fn queue_json(q: &QueueInfo) -> Value {
    let rate = q.limits.rate.as_ref();
    json!({
        "name": q.name,
        "running": q.running,
        "not_started": q.not_started,
        "max_running": q.limits.max_running,
        "rate": rate.map(|r| {
            let period = u64::try_from(r.period.as_millis()).unwrap_or(u64::MAX);
            json!({"limit": r.limit, "period_ms": period})
        }),
    })
}

fn details_json(run: &RunDetails, payloads: bool) -> Value {
    let payload = |p: &Payload| payload_json(p, payloads);
    let mut value = run_json(&run.info);
    value["input"] = run.input.as_ref().map(payload).into();
    value["outcome"] = run
        .info
        .outcome
        .as_ref()
        .map(|o| outcome_json(o, payloads))
        .into();
    value["steps"] = run
        .steps
        .iter()
        .map(|s| {
            json!({
                "branch": s.pos.branch(),
                "index": s.pos.index(),
                "name": s.name,
                "attempts": s.attempts,
                "finished_at_ms": s.finished_at_ms,
                "outcome": outcome_json(&s.outcome, payloads),
            })
        })
        .collect();
    value["retrying"] = run
        .retrying
        .iter()
        .map(|s| {
            json!({
                "branch": s.pos.branch(),
                "index": s.pos.index(),
                "name": s.name,
                "failures": s.failures,
                "failed_at_ms": s.failed_at_ms,
                "last_error": payload(&s.last_error),
            })
        })
        .collect();
    value["waiting"] = run
        .waiting
        .iter()
        .map(|s| {
            json!({
                "branch": s.pos.branch(),
                "index": s.pos.index(),
                "name": s.name,
                "deadline_ms": s.deadline_ms,
                "is_sleep": s.is_sleep,
                "not_yet": s.not_yet.map(|n| json!({
                    "attempts": n.attempts,
                    "since_ms": n.since_ms,
                })),
            })
        })
        .collect();
    value["unread"] = run
        .unread
        .iter()
        .map(|(topic, n)| json!({"topic": topic, "messages": n}))
        .collect();
    value["patches"] = run
        .patches
        .iter()
        .map(|(pos, name)| json!({"branch": pos.branch(), "index": pos.index(), "name": name}))
        .collect();
    value
}

fn outcome_json(outcome: &Outcome, payloads: bool) -> Value {
    let (ok, p) = match outcome {
        Outcome::Ok(p) => (true, p),
        Outcome::Err(p) => (false, p),
    };
    json!({"ok": ok, "payload": payload_json(p, payloads)})
}

/// Exactly one of `json`, `text` and `hex` is present when contents are shown.
fn payload_json(p: &Payload, show: bool) -> Value {
    let mut value = json!({"encoding": p.encoding, "bytes": p.bytes.len()});
    if show || ENGINE_MADE.contains(&p.encoding.as_str()) {
        if p.encoding == "json"
            && let Ok(parsed) = serde_json::from_slice::<Value>(&p.bytes)
        {
            value["json"] = parsed;
        } else if let Ok(t) = std::str::from_utf8(&p.bytes) {
            value["text"] = t.into();
        } else {
            value["hex"] = text::hex(&p.bytes).into();
        }
    }
    value
}
