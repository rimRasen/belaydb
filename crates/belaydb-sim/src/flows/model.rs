//! The reference: G6, G8, G9, G12, G13 and G18 as the simplest in-memory code. It
//! predicts the result of every engine call of the simulation exactly.

use std::collections::{BTreeMap, BTreeSet};

use belaydb_core::{
    CANCELLED_ENCODING, CHILD_ENCODING, FailOutcome, NOT_FOUND_ENCODING, Outcome, ParkOutcome,
    Payload, PostponeOutcome, QueueLimits, SEND_ENCODING, SLEEP_ENCODING, StepPos,
    TIMEOUT_ENCODING, UNDELIVERABLE_ENCODING, WaitOutcome, WorkflowStatus,
};

pub(super) fn text(encoding: &str, body: &str) -> Payload {
    Payload::new(body.as_bytes(), encoding).unwrap_or_else(|e| unreachable!("{e}"))
}

/// What a step waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Want {
    Topic(&'static str),
    Run(String),
    /// Only the deadline: a sleep.
    Time,
    /// A step that looks, and may say "not yet".
    Look,
}

/// The executions of an unfinished step that looks.
#[derive(Debug, Default)]
struct Look {
    attempts: u32,
    /// Since its last "not yet".
    failures: u32,
    since: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Suspended {
    No,
    /// Until this time, whatever happens (G8).
    Sleep(u64),
    /// Until something arrives, or this time.
    Wait(Option<u64>),
}

#[derive(Debug)]
pub(super) struct Run {
    created: u64,
    pub queue: Option<&'static str>,
    pub parent: Option<String>,
    pub status: WorkflowStatus,
    output: Option<Outcome>,
    pub attempt: u32,
    pub round: u32,
    /// Expiry of the lease.
    lease: Option<u64>,
    first_claim: Option<u64>,
    /// When it reached a terminal state.
    ended: u64,
    suspended: Suspended,
    /// (topic, body), oldest first.
    pub inbox: Vec<(&'static str, String)>,
    keys: BTreeSet<String>,
    pub steps: BTreeMap<StepPos, Outcome>,
    waits: BTreeMap<StepPos, (Want, Option<u64>)>,
    looks: BTreeMap<StepPos, Look>,
}

impl Run {
    fn pending(&self) -> bool {
        self.status == WorkflowStatus::Pending
    }

    fn record(&mut self, pos: &StepPos, outcome: Outcome) {
        self.waits.remove(pos);
        self.looks.remove(pos);
        self.steps.insert(pos.clone(), outcome);
    }

    fn waits_for(&self, want: &Want) -> bool {
        self.waits.values().any(|(w, _)| w == want)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Sent {
    New,
    Duplicate,
    NotFound,
    Finished(WorkflowStatus),
}

#[derive(Debug, Default)]
pub(super) struct Model {
    pub runs: BTreeMap<String, Run>,
    pub queues: BTreeMap<&'static str, QueueLimits>,
}

impl Model {
    pub fn run(&mut self, id: &str) -> &mut Run {
        self.runs
            .get_mut(id)
            .unwrap_or_else(|| unreachable!("the simulation only uses runs it started: {id}"))
    }

    pub fn start(&mut self, id: &str, queue: Option<&'static str>, parent: Option<&str>, now: u64) {
        let run = Run {
            created: now,
            queue,
            parent: parent.map(str::to_owned),
            status: WorkflowStatus::Pending,
            output: None,
            attempt: 0,
            round: 1,
            lease: None,
            first_claim: None,
            ended: 0,
            suspended: Suspended::No,
            inbox: Vec::new(),
            keys: BTreeSet::new(),
            steps: BTreeMap::new(),
            waits: BTreeMap::new(),
            looks: BTreeMap::new(),
        };
        self.runs.insert(id.to_owned(), run);
    }

    /// G6: is the lease with this attempt number valid?
    pub fn holds(&self, id: &str, attempt: u32, now: u64) -> bool {
        self.runs.get(id).is_some_and(|r| {
            r.pending() && r.attempt == attempt && r.lease.is_some_and(|expires| expires > now)
        })
    }

    pub fn running_in(&self, queue: &str) -> usize {
        let held = |r: &&Run| r.pending() && r.lease.is_some() && r.queue == Some(queue);
        self.runs.values().filter(held).count()
    }

    /// First claims in the window that ends now, newest first.
    fn starts(&self, queue: &str, now: u64) -> Vec<u64> {
        let Some(rate) = self.queues[queue].rate else {
            return Vec::new();
        };
        let mut starts: Vec<u64> = self
            .runs
            .values()
            .filter(|r| r.queue == Some(queue))
            .filter_map(|r| r.first_claim)
            .filter(|t| t + super::ms(rate.period) > now)
            .collect();
        starts.sort_unstable_by(|a, b| b.cmp(a));
        starts
    }

    /// The IDs a claim must hand out, in order. Second: how many due runs the
    /// limits of their queue held back.
    pub fn claim(&mut self, limit: usize, now: u64, expires: u64) -> (Vec<String>, u64) {
        let mut slots: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
        for (name, limits) in &self.queues {
            let max = limits.max_running.map_or(usize::MAX, |n| n as usize);
            let rate = limits.rate.map_or(usize::MAX, |r| r.limit as usize);
            let free = max.saturating_sub(self.running_in(name));
            slots.insert(
                name,
                (free, rate.saturating_sub(self.starts(name, now).len())),
            );
        }
        let mut order: Vec<(u64, String)> = self
            .runs
            .iter()
            .filter(|(_, r)| r.pending())
            .map(|(id, r)| (r.created, id.clone()))
            .collect();
        order.sort();
        let (mut claimed, mut held_back) = (Vec::new(), 0);
        for (_, id) in order {
            if claimed.len() == limit {
                break;
            }
            let run = self.run(&id);
            let due = match (run.lease, run.suspended) {
                (Some(expires), _) => expires <= now,
                (None, Suspended::No) => true,
                (None, Suspended::Sleep(t) | Suspended::Wait(Some(t))) => t <= now,
                (None, Suspended::Wait(None)) => false,
            };
            if !due {
                continue;
            }
            if let (Some(queue), None) = (run.queue, run.lease) {
                let Some((free, starts)) = slots.get_mut(queue) else {
                    unreachable!("queue exists");
                };
                if *free == 0 || (run.first_claim.is_none() && *starts == 0) {
                    held_back += 1;
                    continue;
                }
                *free = free.saturating_sub(1);
                *starts = starts.saturating_sub(usize::from(run.first_claim.is_none()));
            }
            run.attempt += 1;
            run.lease = Some(expires);
            run.first_claim.get_or_insert(now);
            run.suspended = Suspended::No;
            claimed.push(id);
        }
        (claimed, held_back)
    }

    pub fn next_wake(&self, now: u64) -> Option<u64> {
        let mut times = Vec::new();
        for r in self.runs.values().filter(|r| r.pending()) {
            let slot = |q: &str| {
                self.queues[q]
                    .max_running
                    .is_none_or(|max| self.running_in(q) < max as usize)
            };
            if r.lease.is_some() || !r.queue.is_none_or(slot) {
                continue;
            }
            match (r.suspended, r.queue) {
                (Suspended::Sleep(t) | Suspended::Wait(Some(t)), _) => times.push(t),
                (Suspended::No, Some(q)) if r.first_claim.is_none() => {
                    if let Some(rate) = self.queues[q].rate {
                        let oldest = self.starts(q, now).get(rate.limit as usize - 1).copied();
                        times.extend(oldest.map(|t| t + super::ms(rate.period)));
                    }
                }
                _ => {}
            }
        }
        times.into_iter().min()
    }

    pub fn renew(&mut self, id: &str, expires: u64) {
        self.run(id).lease = Some(expires);
    }

    pub fn work(&mut self, id: &str, pos: &StepPos, outcome: Outcome) {
        self.run(id).record(pos, outcome);
    }

    /// Returns the deadline.
    pub fn sleep(&mut self, id: &str, pos: &StepPos, until: u64) {
        let run = self.run(id);
        run.record(pos, Outcome::Ok(text(SLEEP_ENCODING, &until.to_string())));
        run.suspended = Suspended::Sleep(until);
        run.lease = None;
    }

    pub fn send(&mut self, to: &str, topic: &'static str, body: &str, key: Option<&str>) -> Sent {
        let Some(run) = self.runs.get_mut(to) else {
            return Sent::NotFound;
        };
        if key.is_some_and(|k| run.keys.contains(k)) {
            return Sent::Duplicate;
        }
        if !run.pending() {
            return Sent::Finished(run.status);
        }
        run.keys.extend(key.map(str::to_owned));
        run.inbox.push((topic, body.to_owned()));
        if matches!(run.suspended, Suspended::Wait(_)) && run.waits_for(&Want::Topic(topic)) {
            run.suspended = Suspended::No;
        }
        Sent::New
    }

    pub fn send_step(
        &mut self,
        id: &str,
        pos: &StepPos,
        to: &str,
        topic: &'static str,
        body: &str,
        key: Option<&str>,
    ) -> Outcome {
        let outcome = match self.send(to, topic, body, key) {
            Sent::New => Outcome::Ok(text(SEND_ENCODING, "sent")),
            Sent::Duplicate => Outcome::Ok(text(SEND_ENCODING, "duplicate")),
            Sent::NotFound => Outcome::Err(text(UNDELIVERABLE_ENCODING, "not_found")),
            Sent::Finished(s) => {
                let status = format!("{s:?}").to_lowercase();
                Outcome::Err(text(UNDELIVERABLE_ENCODING, &status))
            }
        };
        self.run(id).record(pos, outcome.clone());
        outcome
    }

    pub fn spawn(
        &mut self,
        id: &str,
        pos: &StepPos,
        child: &str,
        queue: Option<&'static str>,
        now: u64,
    ) -> Outcome {
        self.start(child, queue, Some(id), now);
        let outcome = Outcome::Ok(text(CHILD_ENCODING, child));
        self.run(id).record(pos, outcome.clone());
        outcome
    }

    /// The outcome if the wait is over, without looking at any deadline.
    fn arrived(&self, id: &str, want: &Want) -> Option<Outcome> {
        match want {
            Want::Topic(topic) => {
                let (_, body) = self.runs[id].inbox.iter().find(|(t, _)| t == topic)?;
                Some(Outcome::Ok(text("json", body)))
            }
            Want::Run(target) => match self.runs.get(target) {
                None => Some(Outcome::Err(text(NOT_FOUND_ENCODING, target))),
                Some(run) if run.status == WorkflowStatus::Cancelled => {
                    Some(Outcome::Err(text(CANCELLED_ENCODING, target)))
                }
                Some(run) => run.output.clone(),
            },
            Want::Time | Want::Look => None,
        }
    }

    pub fn wait(
        &mut self,
        id: &str,
        pos: &StepPos,
        want: &Want,
        timeout: Option<u64>,
        now: u64,
    ) -> WaitOutcome {
        let known = self.runs[id].waits.get(pos).map(|(_, deadline)| *deadline);
        let deadline = known.unwrap_or(timeout.map(|t| now + t));
        let arrived = self.arrived(id, want);
        let run = self.run(id);
        let outcome = match (arrived, deadline) {
            (Some(outcome), _) => {
                if let Want::Topic(topic) = want {
                    let first = run.inbox.iter().position(|(t, _)| t == topic);
                    run.inbox.remove(first.unwrap_or(0));
                }
                outcome
            }
            (None, Some(d)) if d <= now && *want == Want::Time => {
                Outcome::Ok(text(SLEEP_ENCODING, &d.to_string()))
            }
            (None, Some(d)) if d <= now => Outcome::Err(text(TIMEOUT_ENCODING, &d.to_string())),
            (None, deadline_ms) => {
                run.waits.insert(pos.clone(), (want.clone(), deadline_ms));
                return WaitOutcome::Waiting { deadline_ms };
            }
        };
        run.record(pos, outcome.clone());
        WaitOutcome::Done(outcome)
    }

    /// G18: until when the step must not be executed again.
    pub fn postponed_until(&self, id: &str, pos: &StepPos, now: u64) -> Option<u64> {
        let (_, until) = self.runs[id].waits.get(pos)?;
        until.filter(|t| *t > now)
    }

    /// The step was executed and says "not yet".
    pub fn postpone(
        &mut self,
        id: &str,
        pos: &StepPos,
        delay: u64,
        limit: Option<(u64, Outcome)>,
        now: u64,
    ) -> PostponeOutcome {
        let run = self.run(id);
        let look = run.looks.entry(pos.clone()).or_default();
        look.attempts += 1;
        look.failures = 0;
        let attempts = look.attempts;
        let since = *look.since.get_or_insert(now);
        let mut until_ms = now + delay;
        if let Some((time, error)) = limit {
            if since + time <= now {
                run.record(pos, error);
                return PostponeOutcome::TimedOut { attempts };
            }
            until_ms = until_ms.min(since + time);
        }
        run.waits.insert(pos.clone(), (Want::Look, Some(until_ms)));
        PostponeOutcome::Postponed { until_ms }
    }

    /// The step was executed and failed; it is retried without a delay.
    pub fn fail(
        &mut self,
        id: &str,
        pos: &StepPos,
        error: Outcome,
        max_attempts: u32,
        now: u64,
    ) -> FailOutcome {
        let run = self.run(id);
        let look = run.looks.entry(pos.clone()).or_default();
        look.attempts += 1;
        look.failures += 1;
        let (attempts, failures) = (look.attempts, look.failures);
        if failures >= max_attempts {
            run.record(pos, error);
            return FailOutcome::GaveUp { attempts };
        }
        run.suspended = Suspended::Sleep(now);
        run.lease = None;
        FailOutcome::RetryScheduled {
            failures,
            wake_at_ms: now,
        }
    }

    /// The step was executed and has its result. Returns its executions.
    pub fn looked(&mut self, id: &str, pos: &StepPos, outcome: Outcome) -> u32 {
        let run = self.run(id);
        let attempts = run.looks.get(pos).map_or(0, |look| look.attempts);
        run.record(pos, outcome);
        attempts + 1
    }

    pub fn park(&mut self, id: &str, steps: &[StepPos], now: u64) -> ParkOutcome {
        let waits: Vec<_> = steps
            .iter()
            .map(|p| self.runs[id].waits[p].clone())
            .collect();
        let over = |(want, deadline): &(Want, Option<u64>)| {
            self.arrived(id, want).is_some() || deadline.is_some_and(|d| d <= now)
        };
        if waits.iter().any(over) {
            return ParkOutcome::Ready;
        }
        let wake_at_ms = waits.iter().filter_map(|(_, d)| *d).min();
        let run = self.run(id);
        run.suspended = Suspended::Wait(wake_at_ms);
        run.lease = None;
        ParkOutcome::Parked { wake_at_ms }
    }

    pub fn finish(&mut self, id: &str, status: WorkflowStatus, output: Option<Outcome>, now: u64) {
        let run = self.run(id);
        run.ended = now;
        run.status = status;
        run.output = output;
        run.lease = None;
        run.suspended = Suspended::No;
        run.waits.clear();
        run.looks.clear();
        let ended = Want::Run(id.to_owned());
        for run in self.runs.values_mut() {
            if matches!(run.suspended, Suspended::Wait(_)) && run.waits_for(&ended) {
                run.suspended = Suspended::No;
            }
        }
    }

    /// Go on in a fresh round. Returns the outcomes of the steps of the old one.
    pub fn next_round(&mut self, id: &str) -> Vec<Outcome> {
        let run = self.run(id);
        run.round += 1;
        run.lease = None;
        run.waits.clear();
        run.looks.clear();
        std::mem::take(&mut run.steps).into_values().collect()
    }

    /// Cancel a pending run and its unfinished descendants. Returns how many
    /// descendants.
    pub fn cancel(&mut self, id: &str, now: u64) -> u64 {
        let children: Vec<String> = self
            .runs
            .iter()
            .filter(|(_, r)| r.pending() && r.parent.as_deref() == Some(id))
            .map(|(child, _)| child.clone())
            .collect();
        self.finish(id, WorkflowStatus::Cancelled, None, now);
        children
            .iter()
            .map(|child| 1 + self.cancel(child, now))
            .sum()
    }

    /// Delete families that are over (G14). All are judged by the state at the
    /// beginning. Returns the IDs of the deleted runs.
    pub fn prune(&mut self, older_than: u64, failed: bool, now: u64) -> Vec<String> {
        let roots = self.runs.iter().filter(|(_, r)| r.parent.is_none());
        let gone: Vec<String> = roots
            .map(|(root, _)| self.family(root))
            .filter(|family| {
                family
                    .iter()
                    .all(|id| self.may_go(id, family, older_than, failed, now))
            })
            .flatten()
            .collect();
        for id in &gone {
            self.runs.remove(id);
        }
        gone
    }

    fn family(&self, id: &str) -> BTreeSet<String> {
        let mut all = BTreeSet::from([id.to_owned()]);
        for (child, run) in &self.runs {
            if run.parent.as_deref() == Some(id) {
                all.extend(self.family(child));
            }
        }
        all
    }

    fn may_go(
        &self,
        id: &str,
        family: &BTreeSet<String>,
        older_than: u64,
        failed: bool,
        now: u64,
    ) -> bool {
        let run = &self.runs[id];
        let over = match run.status {
            WorkflowStatus::Pending => false,
            WorkflowStatus::Failed => failed,
            _ => true,
        };
        let counts = run.queue.is_some_and(|q| {
            run.first_claim
                .is_some_and(|t| self.starts(q, now).contains(&t))
        });
        let as_child = Outcome::Ok(text(CHILD_ENCODING, id));
        let needed = self.runs.iter().any(|(other, r)| {
            let can_ask = matches!(r.status, WorkflowStatus::Pending | WorkflowStatus::Failed);
            r.waits_for(&Want::Run(id.to_owned()))
                || can_ask && !family.contains(other) && r.steps.values().any(|o| *o == as_child)
        });
        over && run.ended + older_than <= now && !counts && !needed
    }

    pub fn retry_failed(&mut self, id: &str) {
        let run = self.run(id);
        run.status = WorkflowStatus::Pending;
        run.output = None;
        let branches: BTreeSet<String> = run.steps.keys().map(StepPos::branch).collect();
        for branch in branches {
            let last = run.steps.iter().rfind(|(p, _)| p.branch() == branch);
            if let Some((pos, Outcome::Err(_))) = last {
                let pos = pos.clone();
                run.steps.remove(&pos);
            }
        }
    }
}
