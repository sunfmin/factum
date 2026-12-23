//! The simulation's workers: tasks queued by processes, claimed under
//! leases, reported done or failed, or never, and cancelled, with the
//! promise of how a task ends (ADR 0005) checked after every step. Each
//! step's line has a state of `models/Tasks.tla`.

use super::*;
use crate::domain::{Delivery, Print, task_types};
use factum::{ClaimedTask, RetryPolicy, TaskType};

pub(super) const WORKERS: usize = 3;
const MAX_TASKS: usize = 8;
/// How many attempts each task type declares (`models/Tasks.cfg`).
const ATTEMPTS: u32 = 2;
/// The ordering keys of the deliveries.
const KEYS: [&str; 2] = ["tokyo", "osaka"];

/// The shop's `print` (at most once) and `deliver` (ordered by key, paced),
/// each tried twice.
pub(super) fn types() -> impl Iterator<Item = TaskType> {
    let kept = task_types().into_iter().filter(|t| t.name != "pack");
    kept.map(|t| TaskType {
        retry: RetryPolicy {
            attempts: ATTEMPTS,
            ..t.retry
        },
        ..t
    })
}

type Doing = BoxFuture<Result<Option<ClaimedTask>, Error>>;

struct Worker {
    name: String,
    engine: Arc<Engine<Flaky<MemoryStore>>>,
    flaky: Arc<Flaky<MemoryStore>>,
    /// The claim or the report under way.
    doing: Option<Doing>,
    /// The task it was given and has not reported.
    given: Option<ClaimedTask>,
}

struct Task {
    process: Uuid,
    kind: &'static str,
    /// Its ordering key; empty if it has none.
    key: &'static str,
    /// Which put it was, from 1; 0 before its row is there.
    put: usize,
    /// How many times a worker was given it.
    handed: u32,
    /// What a worker last reported of it: `ok` or `error`.
    said: &'static str,
    /// Whether it was asked to be cancelled.
    cancel: bool,
    /// As the last step left them.
    row: Option<Work>,
    outcome: &'static str,
}

impl Task {
    fn id(&self) -> Uuid {
        step_key(self.process, self.kind)
    }

    /// Whether its claim ends it without running it.
    fn spent(&self) -> bool {
        let row = self.row.as_ref();
        row.is_some_and(|r| r.taken_over && (self.kind == "print" || r.attempts > ATTEMPTS))
    }
}

#[derive(Default)]
pub(super) struct Tasks {
    tasks: Vec<Task>,
    workers: Vec<Worker>,
    hired: u32,
    /// Until when the tasks that ended pace each key.
    paces: BTreeMap<&'static str, Instant>,
    /// Whether the step gave a task to a worker, and rightly.
    given: Option<bool>,
}

impl Sim {
    pub(super) fn hire(&mut self) {
        self.tasks.workers = (0..WORKERS).map(|_| self.worker()).collect();
    }

    fn worker(&mut self) -> Worker {
        self.tasks.hired += 1;
        let name = format!("worker-{}", self.tasks.hired);
        let (engine, flaky) = self.handle(&name);
        Worker {
            name,
            engine,
            flaky,
            doing: None,
            given: None,
        }
    }

    /// One event about tasks, chosen from the seed.
    pub(super) fn task_step(&mut self) -> String {
        let i = self.rng.below(WORKERS as u64) as usize;
        match self.rng.below(100) {
            0..12 if self.tasks.tasks.len() < MAX_TASKS => self.queue(),
            12..16 => self.cancel(),
            16..20 => {
                self.tasks.workers[i].flaky.fail_on(Call::Commit);
                let name = &self.tasks.workers[i].name;
                format!("{name}'s next store write fails")
            }
            20..28 => {
                let w = self.worker();
                let old = std::mem::replace(&mut self.tasks.workers[i], w);
                format!("{} stops; {} starts", old.name, self.tasks.workers[i].name)
            }
            _ => {
                let kind = ["print", "deliver", "deliver"][self.rng.below(3) as usize];
                let fails = self.rng.below(3) == 0;
                self.drive_worker(i, kind, fails)
            }
        }
    }

    fn queue(&mut self) -> String {
        let (process, order) = (self.rng.id(), self.rng.id());
        let by = By::Principal("person:ann".into());
        let n = self.rng.below(3) as usize;
        let (kind, key) = KEYS.get(n).map_or(("print", ""), |k| ("deliver", *k));
        now(async {
            let f = &self.front;
            if kind == "print" {
                f.start("print", process, Print { order }, by).await
            } else {
                let store = key.into();
                f.start("delivery", process, Delivery { order, store }, by)
                    .await
            }
        })
        .expect("the process starts");
        self.tasks.tasks.push(Task {
            process,
            kind,
            key,
            put: 0,
            handed: 0,
            said: "",
            cancel: false,
            row: None,
            outcome: "",
        });
        format!("task {} queued: {kind} {key}", self.tasks.tasks.len() - 1)
    }

    fn cancel(&mut self) -> String {
        let pending = |t: &&mut Task| t.row.is_some();
        let mut pending: Vec<_> = self.tasks.tasks.iter_mut().filter(pending).collect();
        if pending.is_empty() {
            return "no task to cancel".into();
        }
        let n = self.rng.below(pending.len() as u64) as usize;
        let t = &mut pending[n];
        t.cancel = true;
        let by = By::Principal("person:ann".into());
        now(self.front.cancel_task(t.id(), by)).expect("a pending task is cancelled");
        format!("task {} cancelled", short(t.id()))
    }

    /// Drives worker `i` a step: the claim or report it is at, or a new
    /// one: of the task it was given, or else a claim of a `kind`.
    fn drive_worker(&mut self, i: usize, kind: &'static str, fails: bool) -> String {
        let w = &mut self.tasks.workers[i];
        let (engine, name) = (w.engine.clone(), w.name.clone());
        if w.doing.is_none() {
            w.doing = Some(match w.given.take() {
                None => {
                    Box::pin(async move { engine.claim_task(kind, &name, 20_000).await }) as Doing
                }
                Some(task) => {
                    let of = |t: &&mut Task| t.id() == task.id;
                    let t = self.tasks.tasks.iter_mut().find(of);
                    t.expect("a task given was queued").said = if fails { "error" } else { "ok" };
                    let result = if fails {
                        Err("jammed".into())
                    } else {
                        Ok(json!("done"))
                    };
                    Box::pin(async move {
                        engine.finish_task(&task, result, &name).await?;
                        Ok(None)
                    })
                }
            });
        }
        let doing = w.doing.as_mut().expect("something to do");
        let Some(done) = drive(doing) else {
            return format!("{} {}", w.name, WROTE.lock().unwrap());
        };
        w.doing = None;
        match done {
            Ok(Some(task)) => {
                let event = format!("{} is given task {}", w.name, short(task.id));
                let of = |t: &&mut Task| t.id() == task.id;
                let t = self.tasks.tasks.iter_mut().find(of);
                let t = t.expect("a task given was queued");
                let once = t.kind != "print" || t.handed == 0 || t.said == "error";
                t.handed += 1;
                self.tasks.given = Some(once && t.handed <= ATTEMPTS);
                w.given = Some(task);
                event
            }
            Ok(None) => format!("{} is done", w.name),
            Err(e) => format!("{}: {e}", w.name),
        }
    }

    /// A step of settling for worker `i`; whether its turn is over: it was
    /// given a task and reported it done, or there was none.
    pub(super) fn settle_work(&mut self, i: usize) -> (String, bool) {
        let kind = ["print", "deliver"][i % 2];
        let event = self.drive_worker(i, kind, false);
        let w = &self.tasks.workers[i];
        (event, w.doing.is_none() && w.given.is_none())
    }

    pub(super) fn tasks_finished(&self) -> bool {
        self.tasks
            .tasks
            .iter()
            .all(|t| now(self.front.process(t.process)).is_ok_and(|v| v.finished.is_some()))
    }

    /// Reads each task as the step left it, and whether it went from the
    /// state before as ADR 0005 promises: `None` if no task was claimed,
    /// given or ended.
    pub(super) fn tasks_seen(&mut self) -> Option<bool> {
        let mut holds = self.tasks.given.take();
        let now_is = self.front.now();
        for i in 0..self.tasks.tasks.len() {
            let t = &self.tasks.tasks[i];
            let row = self.work(WorkKind::Task, t.id());
            let step = now(self.front.process(t.process)).ok();
            let step = step.and_then(|v| v.progress.outcome(t.kind).map(outcome_name));
            let outcome = step.unwrap_or("");
            let attempts = |r: &Option<Work>| r.as_ref().map_or(0, |r| r.attempts);
            let mut check = |held: bool| holds = Some(holds.unwrap_or(true) && held);
            if attempts(&row) > attempts(&t.row) {
                check(self.claimed_in_turn(i, now_is));
            }
            if outcome != t.outcome {
                let held = t.row.as_ref().is_some_and(|r| r.lease.is_some());
                check(match outcome {
                    "ok" => held && t.said == "ok",
                    "failed" => held && t.said == "error" && attempts(&t.row) >= ATTEMPTS,
                    "unknown" => held && t.spent(),
                    "cancelled" => t.cancel,
                    _ => false,
                });
            }
            let ended = t.outcome.is_empty() && !outcome.is_empty();
            let put = 1 + self.tasks.tasks.iter().filter(|t| t.put > 0).count();
            if ended && !t.key.is_empty() {
                let until = self.paced_until(t.process);
                let pace = self.tasks.paces.entry(t.key).or_insert(until);
                *pace = until.max(*pace);
            }
            let t = &mut self.tasks.tasks[i];
            if t.put == 0 && row.is_some() {
                t.put = put;
            }
            (t.row, t.outcome) = (row, outcome);
        }
        holds
    }

    /// Whether task `i` may be claimed now: of its ordering key no other is
    /// held, every one put before it has ended, and their pace has passed.
    fn claimed_in_turn(&self, i: usize, now: Instant) -> bool {
        let t = &self.tasks.tasks[i];
        let paced = self.tasks.paces.get(t.key).is_some_and(|p| *p > now);
        let mut rivals = (self.tasks.tasks.iter().enumerate())
            .filter(|(j, u)| *j != i && !t.key.is_empty() && u.key == t.key);
        !paced
            && rivals.all(|(_, u)| {
                let held = u.row.as_ref().is_some_and(|r| r.lease.is_some());
                let first = u.put > 0 && u.put < t.put;
                !held && !(first && u.outcome.is_empty())
            })
    }

    /// Until when a delivery that ended paces its key: from when its end was
    /// decided, as its event says.
    fn paced_until(&self, process: Uuid) -> Instant {
        let stream = StreamId::new(factum_core::PROCESS, process);
        let events = now(self.front.history(&stream)).unwrap_or_default();
        let ended = events.iter().rfind(|e| e.kind == "StepRecorded");
        let interval = types().map(|t| t.key_interval_ms).max().unwrap_or(0);
        ended.map_or(Instant(0), |e| e.meta.now.plus(interval))
    }

    /// The state of `models/Tasks.tla`.
    pub(super) fn tasks_state(&self) -> (Value, Value) {
        let now = self.front.now();
        let tasks = self.tasks.tasks.iter().map(|t| {
            json!({
                "type": t.kind,
                "key": t.key,
                "put": t.put,
                "row": row_state(t.row.as_ref()),
                "handed": t.handed,
                "said": t.said,
                "cancel": t.cancel,
                "outcome": t.outcome,
            })
        });
        let paces = self.tasks.paces.iter();
        let paced = paces.filter(|(_, until)| **until > now).map(|(k, _)| k);
        (tasks.collect(), paced.map(|k| json!(k)).collect())
    }
}
