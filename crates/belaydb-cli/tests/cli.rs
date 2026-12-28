//! The command line as a user sees it: arguments in; output and exit code out.

#![allow(clippy::unwrap_used, missing_docs)]

use std::ffi::OsString;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use belaydb_cli::{EXIT_FAILED, EXIT_OK, EXIT_USAGE};
use belaydb_core::{
    ChildStart, Engine, EngineConfig, Lease, ManualClock, Outcome, Payload, QueueLimits, RateLimit,
    RetryPolicy, StepCall, StepPos, WorkerId, WorkflowId,
};
use belaydb_storage::{Store, StoreConfig};
use serde_json::{Value, json};

const T0: u64 = 1_767_225_600_000; // 2026-01-01 00:00:00Z
const SECRET: &str = "hunter2";

struct Fixture {
    clock: Arc<ManualClock>,
    /// Stands for the application using the file; stays open all the time.
    engine: Engine,
    // Last, so that the database is closed before its folder is deleted.
    dir: tempfile::TempDir,
}

struct Ran {
    code: u8,
    out: String,
    err: String,
}

fn wid(s: &str) -> WorkflowId {
    WorkflowId::new(s).unwrap()
}

fn json_payload(v: &Value) -> Payload {
    Payload::new(v.to_string(), "json").unwrap()
}

fn error() -> Payload {
    json_payload(&json!({"type": "ValueError", "message": SECRET}))
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::new(ManualClock::new(T0));
        let store = Arc::new(Store::open(StoreConfig::new(dir.path().join("app.db"))).unwrap());
        let engine = Engine::new(store, clock.clone(), EngineConfig::default());
        Self { dir, clock, engine }
    }

    fn db(&self) -> PathBuf {
        self.dir.path().join("app.db")
    }

    /// Start and claim a run. Later runs are created later.
    fn begin(&self, id: &str, name: &str) -> Lease {
        self.clock.advance(Duration::from_secs(1));
        self.engine
            .start_workflow(&wid(id), name, Some(json_payload(&json!([SECRET]))))
            .unwrap();
        let worker = WorkerId::new("worker-1").unwrap();
        self.engine.claim(&worker, 1).unwrap().pop().unwrap()
    }

    fn fail(&self, id: &str, name: &str) {
        let lease = self.begin(id, name);
        self.engine.complete(&lease, Outcome::Err(error())).unwrap();
    }

    /// `{db}` in `line` stands for the path of the database.
    fn run(&self, line: &str) -> Ran {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = self.run_to(line, &mut out, &mut err);
        Ran {
            code,
            out: String::from_utf8(out).unwrap(),
            err: String::from_utf8(err).unwrap(),
        }
    }

    fn run_to(&self, line: &str, out: &mut dyn Write, err: &mut dyn Write) -> u8 {
        let args = std::iter::once("belaydb").chain(line.split(' '));
        let args = args.map(|a| match a {
            "{db}" => self.db().into_os_string(),
            a => OsString::from(a),
        });
        belaydb_cli::run(args, self.clock.clone(), out, err)
    }

    fn json(&self, line: &str) -> Value {
        let ran = self.run(line);
        serde_json::from_str(&ran.out).unwrap_or_else(|e| panic!("{e}: {}", ran.out))
    }

    fn state(&self, id: &str) -> String {
        self.engine
            .get(&wid(id))
            .unwrap()
            .unwrap()
            .state
            .to_string()
    }
}

#[test]
fn list_shows_what_each_run_is_doing() {
    let f = Fixture::new();
    f.fail("bad", "pay");
    let nap = f.begin("nap", "ship");
    let hour = Duration::from_secs(3600);
    f.engine.sleep(&nap, 0, "sleep", hour).unwrap();
    f.begin("busy", "ship");

    let ran = f.run("list {db}");
    assert_eq!((ran.code, ran.err.as_str()), (EXIT_OK, ""));
    assert_eq!(
        ran.out,
        "\
RUN   WORKFLOW  STATE     CREATED
busy  ship      running   2026-01-01 00:00:03Z  on worker-1
nap   ship      sleeping  2026-01-01 00:00:02Z  until 2026-01-01 01:00:02Z
bad   pay       failed    2026-01-01 00:00:01Z
"
    );

    let ids = |line: &str| -> Vec<String> {
        let runs = f.json(line);
        let id = |r: &Value| r["id"].as_str().unwrap().to_owned();
        runs.as_array().unwrap().iter().map(id).collect()
    };
    assert_eq!(ids("list {db} --json --state sleeping"), ["nap"]);
    assert_eq!(ids("--json list {db} --name ship"), ["busy", "nap"]);
    assert_eq!(ids("list {db} --json --state completed"), [""; 0]);
    let cut = f.run("list {db} --limit 1");
    assert_eq!(cut.out.lines().count(), 2);
    assert!(cut.err.contains("--limit"), "{}", cut.err);
    assert_eq!(f.run("list {db} --limit 3").err, "");

    assert_eq!(
        f.run("stats {db}").out,
        "\
WORKFLOW  STATE     RUNS
pay       failed    1
ship      running   1
ship      sleeping  1
"
    );
    assert_eq!(f.json("stats {db} --json")[0]["runs"], 1);
}

/// Contents may hold secrets, so nothing prints them unless asked to.
#[test]
fn payloads_are_shown_only_on_request() {
    let f = Fixture::new();
    let lease = f.begin("r", "flow");
    let policy = RetryPolicy {
        max_attempts: 2,
        initial_backoff: Duration::from_secs(10),
        max_backoff: Duration::from_secs(10),
    };
    let big = Payload::new(
        "{\"b\": 123456789012345678901234567890, \"a\": 1.0}",
        "json",
    )
    .unwrap();
    f.engine
        .record_step(&lease, 0, "big", Outcome::Ok(big))
        .unwrap();
    let raw = Payload::new([0xff, 0x00], "raw").unwrap();
    f.engine
        .record_step(&lease, 1, "raw", Outcome::Err(raw))
        .unwrap();
    f.engine
        .fail_step(&lease, 2, "flaky", error(), &policy)
        .unwrap();

    for line in [
        "show {db} r",
        "show {db} r --json",
        "list {db}",
        "list {db} --json",
    ] {
        let ran = f.run(line);
        assert_eq!(ran.code, EXIT_OK);
        assert!(!(ran.out + &ran.err).contains(SECRET), "{line}");
    }
    let hidden = f.run("show {db} r");
    assert!(hidden.out.contains("11 bytes, json"), "{}", hidden.out);
    assert!(hidden.err.contains("--payloads"), "{}", hidden.err);

    let text = f.run("show {db} r --payloads");
    assert!(
        text.out.contains(r#"input     ["hunter2"]"#),
        "{}",
        text.out
    );
    assert!(text.out.contains("raw, hex ff00"), "{}", text.out);
    assert_eq!(text.err, "");

    let shown = f.run("show {db} r --payloads --json").out;
    // Exactly as stored: digits not rounded, keys not sorted.
    assert!(shown.contains("123456789012345678901234567890"), "{shown}");
    assert!(shown.find("\"b\"") < shown.find("\"a\""), "{shown}");
    let shown: Value = serde_json::from_str(&shown).unwrap();
    assert_eq!(shown["input"]["json"], json!([SECRET]));
    assert_eq!(shown["steps"][1]["outcome"]["payload"]["hex"], "ff00");
    assert_eq!(shown["steps"][1]["outcome"]["ok"], false);
    assert_eq!(
        shown["retrying"][0]["last_error"]["json"]["message"],
        SECRET
    );
    assert_eq!(shown["retrying"][0]["failures"], 1);
}

/// What the engine itself wrote holds no user data and needs no flag.
#[test]
fn sleeps_and_given_up_runs_are_explained() {
    let f = Fixture::new();
    let second = Duration::from_secs(1);
    let lease = f.begin("r", "flow");
    f.engine.sleep(&lease, 0, "sleep", second).unwrap();
    f.clock.advance(second);
    let worker = WorkerId::new("w").unwrap();
    let claim = || f.engine.claim(&worker, 1).unwrap().pop();
    f.engine
        .sleep(&claim().unwrap(), 0, "sleep", second)
        .unwrap();
    // Every worker that takes the run dies, until the engine gives up.
    let mut crashes = 0;
    loop {
        f.clock.advance(Duration::from_secs(60));
        if claim().is_none() {
            break;
        }
        crashes += 1;
        if crashes == 2 {
            f.clock.advance(Duration::from_secs(60));
            let list = f.run("list {db}").out;
            assert!(list.contains("lost its worker 2 times"), "{list}");
        }
    }
    let out = f.run("show {db} r").out;
    assert!(out.contains("slept until 2026-01-01 00:00:02Z"), "{out}");
    assert!(out.contains("given up: it lost its worker"), "{out}");
}

/// A sleep that is still going on in a branch.
#[test]
fn sleeping_branch_is_explained() {
    let f = Fixture::new();
    let lease = f.begin("naps", "order");
    let hour = Duration::from_secs(3600);
    f.engine
        .begin_sleep(&lease, 0, "belaydb.sleep", hour)
        .unwrap();
    f.engine.park(&lease, &[StepPos::from(0)]).unwrap();
    let ran = f.run("show {db} naps").out;
    let line = "0     belaydb.sleep  sleeping             until 2026-01-01 01:00:01Z\n";
    assert!(ran.contains(line), "{ran}");
    assert!(
        ran.contains("state     sleeping until 2026-01-01 01:00:01Z\n"),
        "{ran}"
    );
    let shown = f.json("--json show {db} naps");
    assert_eq!(shown["waiting"][0]["is_sleep"], true);
}

/// A step that said "not yet": how often, since when, and when it is next.
#[test]
fn a_step_that_says_not_yet_is_explained() {
    let f = Fixture::new();
    let lease = f.begin("looks", "order");
    let minute = Duration::from_secs(60);
    for _ in 0..2 {
        f.engine
            .postpone_step(&lease, 0, "look", minute, None)
            .unwrap();
    }
    f.engine.park(&lease, &[StepPos::from(0)]).unwrap();
    let ran = f.run("show {db} looks").out;
    let line =
        "0     look  not yet  2      since 2026-01-01 00:00:01Z  again at 2026-01-01 00:01:01Z\n";
    assert!(ran.contains(line), "{ran}");
    let shown = f.json("--json show {db} looks");
    assert_eq!(shown["waiting"][0]["is_sleep"], false);
    assert_eq!(shown["waiting"][0]["not_yet"]["attempts"], 2);
}

/// G7: a finished run stays finished, and the others are still handled.
#[test]
fn waits_messages_and_children_are_explained() {
    let f = Fixture::new();
    let limits = QueueLimits {
        max_running: Some(2),
        rate: Some(RateLimit {
            limit: 10,
            period: Duration::from_secs(60),
        }),
    };
    f.engine.set_queue("mail", limits).unwrap();
    let lease = f.begin("top", "order");
    let child = ChildStart {
        id: None,
        name: "ship".into(),
        input: None,
        queue: Some("mail".into()),
    };
    let call = StepCall::new("child:ship", None);
    f.engine.start_child(&lease, 0, call, child).unwrap();
    let hour = Some(Duration::from_secs(3600));
    f.engine.recv(&lease, 1, "recv:go", "go", hour).unwrap();
    f.engine.park(&lease, &[StepPos::from(1)]).unwrap();
    let secret = json_payload(&json!(SECRET));
    f.engine.send(&wid("top"), "other", secret, None).unwrap();

    let ran = f.run("show {db} top");
    assert_eq!(
        ran.out,
        "\
run       top
workflow  order
state     waiting at most until 2026-01-01 01:00:01Z
created   2026-01-01 00:00:01Z
updated   2026-01-01 00:00:01Z
claims    1
unread    1 of topic other
input     11 bytes, json

STEP  NAME        RESULT   TRIES  AT                    CONTENT
0     child:ship  ok       1      2026-01-01 00:00:01Z  run top/0
1     recv:go     waiting                               at most until 2026-01-01 01:00:01Z
"
    );
    let shown = f.json("--json show {db} top");
    assert_eq!(shown["waiting"][0]["name"], "recv:go");
    assert_eq!(shown["unread"], json!([{"topic": "other", "messages": 1}]));
    assert_eq!(shown["steps"][0]["outcome"]["payload"]["text"], "top/0");

    assert_eq!(f.json("--json show {db} top")["round"], 1);
    let child = f.run("show {db} top/0").out;
    assert!(child.contains("queue     mail\nparent    top\n"), "{child}");

    let ran = f.run("queues {db}");
    assert_eq!(
        ran.out,
        "\
QUEUE  RUNNING  AT MOST  NOT STARTED  STARTS
mail   0        2        1            10 per 60s
"
    );
    let queues = f.json("--json queues {db}");
    let rate = json!({"limit": 10, "period_ms": 60000});
    assert_eq!(queues[0]["rate"], rate);

    // Cancelling reaches the child.
    f.run("cancel {db} top");
    assert_eq!(f.state("top/0"), "cancelled");
}

#[test]
fn schedules_are_shown_and_removed() {
    let f = Fixture::new();
    assert_eq!(f.run("schedules {db}").out, "no schedules\n");
    let schedule = belaydb_core::Schedule {
        workflow: "report".into(),
        cron: "0 8 * * MON".into(),
        timezone: "Europe/Berlin".into(),
        input: None,
        queue: None,
        max_delay: Some(Duration::from_secs(60)),
    };
    f.engine.set_schedule("weekly", schedule).unwrap();
    // 2026-01-01 was a Thursday.
    assert_eq!(
        f.run("schedules {db}").out,
        "\
SCHEDULE  WORKFLOW  CRON         ZONE           QUEUE  NEXT                  LAST
weekly    report    0 8 * * MON  Europe/Berlin         2026-01-05 07:00:00Z
"
    );
    let shown = f.json("--json schedules {db}");
    assert_eq!(shown[0]["max_delay_ms"], 60_000);
    assert_eq!(shown[0]["last_at_ms"], json!(null));

    let ran = f.run("unschedule {db} nothing weekly");
    assert_eq!(ran.out, "removed weekly\n");
    assert!(ran.err.contains("no schedule \"nothing\""), "{}", ran.err);
    assert_eq!(f.json("--json schedules {db}"), json!([]));
}

#[test]
fn cancel_reports_each_run() {
    let f = Fixture::new();
    f.fail("bad", "a");
    f.begin("busy", "a");
    let ran = f.run("cancel {db} bad nope busy");
    assert_eq!(ran.code, EXIT_FAILED);
    assert_eq!(ran.out, "cancelled busy\n");
    assert_eq!(ran.err.lines().count(), 2, "{}", ran.err);
    assert_eq!(f.state("busy"), "cancelled");
    assert_eq!(f.state("bad"), "failed");
    assert_eq!(f.run("cancel {db} busy").code, EXIT_OK);
    let results = f.json("cancel {db} busy nope --json");
    assert_eq!(results[0], json!({"id": "busy", "ok": true}));
    assert_eq!(results[1]["ok"], false);
}

#[test]
fn retry_one_or_all_failed_runs() {
    let f = Fixture::new();
    for (id, name) in [("a1", "a"), ("a2", "a"), ("a3", "a"), ("b1", "b")] {
        f.fail(id, name);
    }
    f.engine.start_workflow(&wid("new"), "a", None).unwrap();
    f.engine.cancel(&wid("new")).unwrap();

    assert_eq!(f.run("retry {db} a1").out, "queued again: a1\n");
    assert_eq!(f.state("a1"), "ready");
    assert_eq!(f.run("retry {db} a1").code, EXIT_FAILED);
    let ran = f.run("retry {db} --all --name a");
    assert_eq!((ran.code, ran.out.lines().count()), (EXIT_OK, 2));
    assert_eq!(f.state("b1"), "failed");
    assert_eq!(f.run("retry {db} --all").out, "queued again: b1\n");
    let none = f.run("retry {db} --all");
    assert_eq!((none.code, none.out.as_str()), (EXIT_OK, ""));
    assert_eq!(f.state("new"), "cancelled");
}

#[test]
fn wrong_use_is_refused_without_side_effects() {
    let f = Fixture::new();
    for line in [
        "",
        "list",
        "list {db} --state odd",
        "cancel {db}",
        "retry {db}",
        "retry {db} x --all",
        "retry {db} x --name a",
    ] {
        let ran = f.run(line);
        assert_eq!(ran.code, EXIT_USAGE, "{line}");
        assert!(ran.out.is_empty() && !ran.err.is_empty(), "{line}");
    }
    assert_eq!(f.run("--help").code, EXIT_OK);
    assert_eq!(f.run("show {db} nope").code, EXIT_FAILED);

    let typo = f.dir.path().join("typo.db");
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let args = [
        "belaydb".into(),
        "list".into(),
        typo.clone().into_os_string(),
    ];
    let code = belaydb_cli::run(args, f.clock.clone(), &mut out, &mut err);
    assert_eq!(code, EXIT_FAILED);
    assert!(String::from_utf8(err).unwrap().contains("no database at"));
    assert!(!typo.exists());
}

/// A stored string must not be able to control the operator's terminal.
#[test]
fn stored_escape_sequences_are_not_printed_raw() {
    let f = Fixture::new();
    let lease = f.begin("r", "flow");
    let evil = Payload::new("\"\u{1b}[2J\u{9b}2J\"", "json").unwrap();
    f.engine.complete(&lease, Outcome::Ok(evil)).unwrap();
    for line in ["show {db} r --payloads", "show {db} r --payloads --json"] {
        let out = f.run(line).out;
        assert!(out.contains("2J"), "{out}");
        assert!(!out.contains(['\u{1b}', '\u{9b}']), "{out:?}");
    }
}

/// `belaydb list app.db | head` must end quietly.
#[test]
fn a_closed_pipe_is_not_an_error() {
    struct Closed(io::ErrorKind);
    impl Write for Closed {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(self.0.into())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let f = Fixture::new();
    let mut err = Vec::new();
    let mut run = |kind| f.run_to("list {db}", &mut Closed(kind), &mut err);
    assert_eq!(run(io::ErrorKind::BrokenPipe), EXIT_OK);
    assert_eq!(run(io::ErrorKind::StorageFull), EXIT_FAILED);
    assert!(String::from_utf8(err).unwrap().contains("cannot write"));
}

/// G14: only what is old enough, only counted when asked, failed runs only on
/// request.
#[test]
fn prune_deletes_old_finished_runs() {
    let f = Fixture::new();
    let done = f.begin("done", "flow");
    f.engine
        .complete(&done, Outcome::Ok(json_payload(&json!(1))))
        .unwrap();
    f.fail("bad", "flow");
    f.clock.advance(Duration::from_secs(3 * 24 * 3600));
    f.begin("busy", "flow");
    let left = || -> Vec<String> {
        let runs = f.json("list {db} --json");
        let id = |r: &Value| r["id"].as_str().unwrap().to_owned();
        runs.as_array().unwrap().iter().map(id).collect()
    };

    assert_eq!(f.run("prune {db} --older-than 4d").out, "deleted 0 runs\n");
    let dry = f.run("prune {db} --older-than 3d --failed --dry-run");
    assert_eq!(
        (dry.code, dry.out.as_str()),
        (EXIT_OK, "would delete 2 runs\n")
    );
    assert_eq!(left(), ["busy", "bad", "done"]);

    let ran = f.run("prune {db} --older-than 72h");
    assert_eq!(
        (ran.out.as_str(), ran.err.as_str()),
        ("deleted 1 run\n", "")
    );
    assert_eq!(left(), ["busy", "bad"]);
    assert_eq!(
        f.json("prune {db} --older-than 4320m --failed --json"),
        json!({"runs": 1, "deleted": true})
    );
    assert_eq!(left(), ["busy"]);

    // Without a unit, or without a time at all, nothing is guessed.
    for wrong in [
        "",
        " --older-than 30",
        " --older-than d",
        " --older-than -1d",
        " --older-than 1w",
    ] {
        let ran = f.run(&format!("prune {{db}}{wrong}"));
        assert_eq!((ran.code, ran.out.as_str()), (EXIT_USAGE, ""), "{wrong}");
    }
    let long = f.run(&format!("prune {{db}} --older-than {}d", u64::MAX));
    assert_eq!(long.code, EXIT_USAGE);
}

#[test]
fn backup_while_the_application_runs() {
    let f = Fixture::new();
    f.engine.start_workflow(&wid("r"), "w", None).unwrap();
    let copy = f.dir.path().join("copy.db");
    let to = copy.to_str().unwrap();
    let ran = f.run(&format!("backup {{db}} {to}"));
    let bytes = std::fs::metadata(&copy).unwrap().len();
    assert_eq!(ran.code, EXIT_OK, "{}", ran.err);
    assert_eq!(ran.out, format!("saved {to} ({bytes} bytes)\n"));

    let again = f.run(&format!("backup {{db}} {to}"));
    assert_eq!(again.code, EXIT_FAILED);
    assert!(again.err.contains("it exists already"), "{}", again.err);
    let json = f.json(&format!("backup {{db}} {to} --replace --json"));
    assert_eq!(json, json!({"backup": to, "bytes": bytes}));
    let listed = f.json(&format!("list {to} --json"));
    assert_eq!(listed[0]["id"], "r");
    // Arguments swapped: the database in use stays.
    let swapped = f.run(&format!("backup {to} {{db}} --replace"));
    assert_eq!(swapped.code, EXIT_FAILED);
    assert_eq!(f.state("r"), "ready");
}
