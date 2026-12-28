//! What `crash-writer` and the tests that kill it agree on: the
//! acknowledgement lines, and the exact content of every run.
//!
//! The content of a run is a pure function of its number, so the harness can
//! check stored bytes without the writer telling it what it wrote. If the
//! writer reported the bytes itself, a wrong value would look right.

use belaydb_core::{EngineResult, Payload, RandomSource, SplitMix64, WorkflowId};

/// Registered name of every run the writer starts.
pub const WORKFLOW_NAME: &str = "crash";

/// How many runs `first-open` starts right after opening: `w1` and so on.
pub const FIRST_RUNS: u64 = 3;

/// Encoding tag of every payload the writer stores.
pub const ENCODING: &str = "raw";

/// One acknowledged engine call. The writer prints it as one line, after the
/// call returned `Ok` and never before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ack {
    /// `start_workflow` returned `Started` for this run (G1).
    Started(u64),
    /// `record_step` returned for this run and step index (G3).
    Step(u64, u32),
    /// `complete` returned for this run (G7).
    Completed(u64),
    /// Something happened in this family of runs (G9, G13).
    Family(u64, Event),
    /// A loop got this far (G17): 0 is its start, then come the steps of the
    /// first round, the switch to the second one, its steps and so on. In
    /// place of a last switch, the run completes.
    Loop(u64, u32),
}

/// Registered name of a loop, run `l{n}`.
pub const LOOP_NAME: &str = "loop";
/// Rounds of a loop.
pub const LOOP_ROUNDS: u32 = 4;
/// Steps in each round. The first is transactional and adds the row
/// `(run, round)` to the user's table `laps`.
pub const LOOP_STEPS: u32 = 2;

/// Workflow ID of loop `n`.
pub fn loop_id(n: u64) -> EngineResult<WorkflowId> {
    WorkflowId::new(format!("l{n}"))
}

/// Inverse of [`loop_id`]. `None` for any other run.
pub fn loop_number(id: &str) -> Option<u64> {
    id.strip_prefix('l')?.parse().ok()
}

/// Registered name of a family's parent, run `p{n}`.
pub const PARENT_NAME: &str = "parent";
/// Registered name of a family's child, run `p{n}/0`.
pub const CHILD_NAME: &str = "child";
/// Topic of the message that a parent gets from outside.
pub const OUTSIDE: &str = "outside";
/// Topic of the message that a parent gets from its child.
pub const REPLY: &str = "reply";

/// What happens in a family, in the order of the parent's steps. The child
/// starts at step 0, the parent takes the message from outside at 1 and the
/// child's at 2, and waits for the child's result at 3. The child sends its
/// message at its step 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Event {
    /// The parent was started (G1).
    ParentStarted,
    /// The message from outside was stored (G9).
    Sent,
    /// The parent started its child (G13).
    ChildStarted,
    /// The parent took the message from outside (G9).
    Taken,
    /// The child sent its message (G9).
    Replied,
    /// The child completed (G7).
    ChildDone,
    /// The parent took the child's message (G9).
    ReplyTaken,
    /// The parent got the child's result (G13).
    Joined,
    /// The parent completed (G7).
    ParentDone,
}

impl Event {
    /// All of them; the position is the event's number.
    pub const ALL: [Event; 9] = [
        Event::ParentStarted,
        Event::Sent,
        Event::ChildStarted,
        Event::Taken,
        Event::Replied,
        Event::ChildDone,
        Event::ReplyTaken,
        Event::Joined,
        Event::ParentDone,
    ];
}

/// Workflow ID of the parent of family `n`.
pub fn parent_id(n: u64) -> EngineResult<WorkflowId> {
    WorkflowId::new(format!("p{n}"))
}

/// Workflow ID that the engine gives the child of family `n`.
pub fn child_id(n: u64) -> EngineResult<WorkflowId> {
    WorkflowId::new(format!("p{n}/0"))
}

/// Family number and whether it is the child. `None` for any other run.
pub fn family_member(id: &str) -> Option<(u64, bool)> {
    let id = id.strip_prefix('p')?;
    let parent = id.strip_suffix("/0");
    let n = parent.unwrap_or(id).parse().ok()?;
    Some((n, parent.is_some()))
}

impl std::fmt::Display for Ack {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Ack::Started(run) => write!(f, "started w{run}"),
            Ack::Step(run, idx) => write!(f, "step w{run} {idx}"),
            Ack::Completed(run) => write!(f, "completed w{run}"),
            Ack::Family(n, event) => write!(f, "family {n} {event:?}"),
            Ack::Loop(n, progress) => write!(f, "loop {n} {progress}"),
        }
    }
}

impl std::str::FromStr for Ack {
    type Err = String;

    fn from_str(line: &str) -> Result<Self, String> {
        let run = |id: &str| run_number(id).ok_or_else(|| format!("bad run id in {line:?}"));
        match line.split(' ').collect::<Vec<_>>()[..] {
            ["started", id] => Ok(Ack::Started(run(id)?)),
            ["step", id, idx] => match idx.parse() {
                Ok(idx) => Ok(Ack::Step(run(id)?, idx)),
                Err(e) => Err(format!("bad step index in {line:?}: {e}")),
            },
            ["completed", id] => Ok(Ack::Completed(run(id)?)),
            ["family", n, name] => {
                let event = Event::ALL.into_iter().find(|e| format!("{e:?}") == name);
                match (n.parse(), event) {
                    (Ok(n), Some(event)) => Ok(Ack::Family(n, event)),
                    _ => Err(format!("bad family event: {line:?}")),
                }
            }
            ["loop", n, progress] => match (n.parse(), progress.parse()) {
                (Ok(n), Ok(progress)) => Ok(Ack::Loop(n, progress)),
                _ => Err(format!("bad loop progress: {line:?}")),
            },
            _ => Err(format!("not an acknowledgement: {line:?}")),
        }
    }
}

/// Workflow ID of run number `run`.
pub fn run_id(run: u64) -> EngineResult<WorkflowId> {
    WorkflowId::new(format!("w{run}"))
}

/// Inverse of [`run_id`]. `None` for an ID the writer never creates.
pub fn run_number(id: &str) -> Option<u64> {
    id.strip_prefix('w')?.parse().ok()
}

/// Number of steps of run `run`: 1 to 4.
pub fn step_count(run: u64) -> u32 {
    1 + (run % 4) as u32
}

/// Name of step `idx`.
pub fn step_name(idx: u32) -> String {
    format!("s{idx}")
}

/// Whether step `idx` of run `run` is transactional (G5): together with its
/// result it adds the row `(run, idx)` to the table `effects` and one to the
/// number in `total`.
pub fn is_transactional(run: u64, idx: u32) -> bool {
    run % 2 == 1 && idx.is_multiple_of(2)
}

/// A payload the writer stores for a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Slot {
    /// The run's input.
    Input,
    /// The result of the step at this index.
    Step(u32),
    /// The run's output.
    Output,
    /// Input of a family's parent.
    ParentInput,
    /// Output of a family's parent.
    ParentOutput,
    /// Input of a family's child.
    ChildInput,
    /// Output of a family's child.
    ChildOutput,
    /// The message a parent gets from outside.
    Message,
    /// The message a parent gets from its child.
    Reply,
    /// Input of a loop in this round.
    LoopInput(u32),
    /// The result of a loop's step: round, index.
    LoopStep(u32, u32),
    /// Output of a loop.
    LoopOutput,
}

impl Slot {
    /// The slots of a family; `run` is then the family's number.
    pub const FAMILY: [Slot; 6] = [
        Slot::ParentInput,
        Slot::ParentOutput,
        Slot::ChildInput,
        Slot::ChildOutput,
        Slot::Message,
        Slot::Reply,
    ];
}

/// The only correct bytes for `slot` of run `run`.
///
/// Starts with a readable label, so bytes that belong to another run or step
/// can be recognised in a failure message, followed by filler derived from
/// the label. One payload in eight is larger than SQLite stores inline (about
/// 1 kB), so that overflow pages take part in the crashes too.
pub fn expected_bytes(run: u64, slot: Slot) -> Vec<u8> {
    let label = match slot {
        Slot::Input => format!("w{run}/input:"),
        Slot::Step(idx) => format!("w{run}/{idx}:"),
        Slot::Output => format!("w{run}/output:"),
        other => format!("p{run}/{other:?}:"),
    };
    // FNV-1a, only to turn the label into a seed.
    let seed = label.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    let mut rng = SplitMix64::from_seed(seed);
    let filler = if rng.next_below(8) == 0 {
        1_500 + rng.next_below(1_500)
    } else {
        rng.next_below(100)
    };
    let len = label.len() + filler as usize;
    let mut bytes = label.into_bytes();
    while bytes.len() < len {
        bytes.extend_from_slice(&rng.next_u64().to_le_bytes());
    }
    bytes.truncate(len);
    bytes
}

/// [`expected_bytes`] as an engine payload.
pub fn expected_payload(run: u64, slot: Slot) -> EngineResult<Payload> {
    Payload::new(expected_bytes(run, slot), ENCODING)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn acknowledgements_round_trip() {
        let family = Event::ALL.map(|e| Ack::Family(7, e));
        for ack in [
            Ack::Started(7),
            Ack::Step(7, 3),
            Ack::Completed(7),
            Ack::Loop(7, 5),
        ]
        .into_iter()
        .chain(family)
        {
            assert_eq!(ack.to_string().parse(), Ok(ack));
        }
        for bad in [
            "",
            "w7",
            "started 7",
            "step w7",
            "step w7 x",
            "completed w",
            "family 7 X",
            "loop 7",
            "loop 7 x",
        ] {
            assert!(bad.parse::<Ack>().is_err(), "{bad:?}");
        }
    }

    /// Otherwise the harness could not tell one step's result from another's.
    #[test]
    fn every_slot_has_its_own_bytes() {
        let mut seen = std::collections::BTreeSet::new();
        for run in 0..200 {
            let steps = (0..step_count(run)).map(Slot::Step);
            let rounds = (1..=LOOP_ROUNDS).flat_map(|r| {
                let steps = (0..LOOP_STEPS).map(move |i| Slot::LoopStep(r, i));
                steps.chain([Slot::LoopInput(r)])
            });
            let single = [Slot::Input, Slot::Output, Slot::LoopOutput];
            for slot in steps.chain(rounds).chain(single).chain(Slot::FAMILY) {
                let bytes = expected_bytes(run, slot);
                assert_eq!(bytes, expected_bytes(run, slot));
                assert!(seen.insert(bytes), "run {run} {slot:?}");
            }
        }
        assert!(seen.iter().any(|b| b.len() > 1_500));
    }
}
