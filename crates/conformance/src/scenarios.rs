//! One function per guarantee. Each opens a world on the backend and uses
//! the engine as a program would.
//!
//! The helpers below are the shop in a scenario's words: they alone know how
//! its everyday commands, processes and order list are spelled to the engine.
//! A scenario spells a call out only where that call is what it checks.

use std::sync::atomic::Ordering;

use factum::{
    Clock, Engine, Error, Event, Finished, Op, Options, Outcome, Query, Store, StreamId,
    Submission, Uuid, Value, Version, codes,
};
use factum_core::{
    Position, Recurring, Work, WorkChange, WorkKind, recurring_key, recurring_stream, schedule_key,
    start_key, step_key,
};
use factum_store::{AnswerResult, Append, Batch, Checkpoint, StoreError, Unit};
use serde_json::json;

use crate::domain::{
    AskAgain, EXPIRES_MS, LIMIT, OrderList, PICKUP_MS, PayOrder, TALLY, unwritable,
};
use crate::flaky::{Call, appends, records_step};
use crate::{Backend, World, ann, id, refused, sub};

fn order(id: Uuid) -> StreamId {
    StreamId::new("order", id)
}

fn kinds(events: &[Event]) -> Vec<&str> {
    events.iter().map(|e| e.kind.as_str()).collect()
}

async fn place<S: Store>(e: &Engine<S>, total: i64) -> Uuid {
    let o = id();
    place_as(e, o, total).await;
    o
}

/// Places the order under the id `o`, for a scenario that knew it before.
async fn place_as<S: Store>(e: &Engine<S>, o: Uuid, total: i64) {
    e.submit(sub("order.place", json!({ "order": o, "total": total })))
        .await
        .unwrap();
}

/// Closes order `o`; answers its `OrderClosed`.
async fn close<S: Store>(e: &Engine<S>, o: Uuid) -> Event {
    let closed = e.submit(sub("order.close", json!({ "order": o }))).await;
    closed.unwrap().events.remove(0)
}

async fn pay<S: Store>(e: &Engine<S>, o: Uuid) {
    e.submit(sub("order.pay", json!({ "order": o, "charge": "cash" })))
        .await
        .unwrap();
}

async fn status<S: Store>(e: &Engine<S>, o: Uuid) -> Value {
    e.state(&order(o)).await.unwrap()["status"].clone()
}

async fn count<S: Store>(e: &Engine<S>, o: Uuid, kind: &str) -> usize {
    e.history(&order(o))
        .await
        .unwrap()
        .iter()
        .filter(|ev| ev.kind == kind)
        .count()
}

/// The order list's rows, as `e` reads them.
async fn listed<S: Store>(e: &Engine<S>) -> Vec<(String, Value)> {
    e.rows("orders", "orders").await.unwrap()
}

/// Order `o`'s row of the order list, as `e` reads it.
async fn listing<S: Store>(e: &Engine<S>, o: Uuid) -> Option<Value> {
    e.row("orders", "orders", &o.to_string()).await.unwrap()
}

async fn finished<S: Store>(e: &Engine<S>, p: Uuid) -> Option<Finished> {
    e.process(p).await.unwrap().finished
}

async fn completed<S: Store>(e: &Engine<S>, p: Uuid) -> bool {
    matches!(finished(e, p).await, Some(Finished::Completed(_)))
}

/// A new process of `name`, one whose input is only its order, for `o`.
async fn start<S: Store>(e: &Engine<S>, name: &str, o: Uuid) -> Uuid {
    let p = id();
    e.start(name, p, json!({ "order": o }), ann())
        .await
        .unwrap();
    p
}

async fn checkout<S: Store>(e: &Engine<S>, total: i64) -> (Uuid, Uuid) {
    let o = place(e, total).await;
    let p = id();
    e.start("checkout", p, json!({ "order": o, "total": total }), ann())
        .await
        .unwrap();
    (o, p)
}

/// A paid order, and the fulfil process its payment started.
async fn fulfilling<S: Store>(e: &Engine<S>) -> (Uuid, Uuid) {
    let o = place(e, 100).await;
    pay(e, o).await;
    e.settle().await.unwrap();
    let paid = e
        .history(&order(o))
        .await
        .unwrap()
        .into_iter()
        .find(|ev| ev.kind == "OrderPaid")
        .unwrap();
    (o, start_key(paid.id, "fulfil"))
}

// ---- commands ----

pub async fn commands_record_and_fold<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let o = id();
    let s = sub("order.place", json!({ "order": o, "total": 500 }));
    let applied = e.submit(s.clone()).await.unwrap();
    assert!(!applied.replayed);
    assert_eq!(kinds(&applied.events), ["OrderPlaced", "CommandScheduled"]);
    let state = e.state(&order(o)).await.unwrap();
    assert_eq!(
        (state["status"].as_str(), state["total"].as_i64()),
        (Some("placed"), Some(500))
    );
    let history = e.history(&order(o)).await.unwrap();
    assert_eq!(
        history.iter().map(|ev| ev.version).collect::<Vec<_>>(),
        [Version(1), Version(2)]
    );
    let meta = &history[0].meta;
    assert_eq!(
        (&meta.by, meta.now, meta.key, meta.command.as_str()),
        (&ann(), w.clock.now(), Some(s.key), "order.place")
    );
    assert!(history[0].position < history[1].position);
    let past_end = e.store().read_stream(&order(o), Version(5)).await;
    assert!(past_end.unwrap().is_empty(), "nothing after the last event");
}

/// A runner on the system clock decides at the wall clock's time, in
/// milliseconds since the Unix epoch.
pub async fn a_runner_on_the_system_clock_decides_at_wall_clock_time<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = Engine::new(
        b.reopen(&w.store),
        std::sync::Arc::new(w.shop(OrderList::default())),
        std::sync::Arc::new(factum::SystemClock),
        "a",
    );
    let wall = || {
        let since = std::time::UNIX_EPOCH.elapsed().unwrap();
        i64::try_from(since.as_millis()).unwrap()
    };
    let before = wall();
    let o = place(&e, 500).await;
    let after = wall();
    let now = e.history(&order(o)).await.unwrap()[0].meta.now.0;
    assert!(
        (before..=after).contains(&now),
        "decided at {now}, not within {before}..={after}"
    );
}

pub async fn unknown_commands_and_bad_params_are_refused<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    // A refusal reads, for people, as its code and then its sentence.
    let teleport = e.submit(sub("order.teleport", json!({}))).await;
    assert_eq!(
        teleport.as_ref().unwrap_err().to_string(),
        "rejected: unknown: no command order.teleport"
    );
    assert_eq!(refused(teleport), "unknown");
    assert_eq!(
        refused(e.submit(sub("order.place", json!({ "order": "o1" }))).await),
        "invalid_params"
    );
    assert_eq!(
        refused(e.start("teleport", id(), json!({}), ann()).await),
        "unknown"
    );
}

pub async fn a_key_replays_its_first_answer_and_refuses_reuse<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let o = id();
    let s = sub("order.place", json!({ "order": o, "total": 500 }));
    let first = e.submit(s.clone()).await.unwrap();
    let again = w.engine("again").submit(s.clone()).await.unwrap();
    assert!(again.replayed);
    assert_eq!(again.events, first.events);
    let mut other = s.clone();
    other.params = json!({ "order": o, "total": 600 });
    assert_eq!(refused(e.submit(other).await), "key_reused");
    assert_eq!(e.history(&order(o)).await.unwrap().len(), 2);
}

pub async fn a_key_another_writer_answered_first_elsewhere_is_reused<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let other = w.engine("b");
    let (mine, theirs) = (id(), id());
    let s = sub("order.place", json!({ "order": mine, "total": 5 }));
    // Another writer answers the key first, with other params, so its
    // events are in another stream: only the key itself tells them apart.
    let mut rival = s.clone();
    rival.params = json!({ "order": theirs, "total": 5 });
    flaky.race_on(
        |u| appends(u, "OrderPlaced"),
        Box::pin(async move {
            other.submit(rival).await.unwrap();
        }),
    );
    assert_eq!(refused(a.submit(s).await), "key_reused");
    assert!(a.history(&order(mine)).await.unwrap().is_empty());
    assert_eq!(count(&a, theirs, "OrderPlaced").await, 1);
}

pub async fn an_answer_that_keeps_nothing_lets_a_resend_decide_again<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    // A refusal, and an answer with no events: neither is kept.
    for command in ["order.pay", "order.pay_when_placed"] {
        let o = id();
        let early = sub(command, json!({ "order": o, "charge": "cash" }));
        let first = e.submit(early.clone()).await;
        if command == "order.pay" {
            assert_eq!(refused(first), "not_placed");
        } else {
            let nothing = first.unwrap();
            assert!(nothing.events.is_empty() && !nothing.replayed, "{command}");
        }
        assert!(
            w.store.answer(early.key).await.unwrap().is_none(),
            "{command}"
        );
        place_as(&e, o, 1).await;
        let applied = e.submit(early.clone()).await.unwrap();
        assert!(!applied.replayed, "{command}: the key decided again");
        assert_eq!(kinds(&applied.events), ["OrderPaid"], "{command}");
        let again = w.engine("again").submit(early).await.unwrap();
        assert!(again.replayed, "{command}");
        assert_eq!(again.events, applied.events, "{command}");
        assert_eq!(count(&e, o, "OrderPaid").await, 1, "{command}");
    }
}

pub async fn a_fault_is_no_answer_and_the_key_decides_again<B: Backend>(b: &B) {
    let w = World::new(b);
    let buggy = w.engine_with(
        factum::Model::new().command::<crate::domain::unreadable::AddUnreadable>(),
        "buggy",
    );
    let c = id();
    let s = sub("counter.add", json!({ "counter": c, "n": 3 }));
    for _ in 0..2 {
        let faulted = buggy.submit(s.clone()).await;
        assert!(matches!(faulted, Err(Error::Fault(_))), "{faulted:?}");
    }
    assert!(w.store.answer(s.key).await.unwrap().is_none());

    let fixed = w.engine("fixed");
    let applied = fixed.submit(s).await.unwrap();
    assert!(!applied.replayed, "the key decided again");
    let state = fixed.state(&StreamId::new("counter", c)).await.unwrap();
    assert_eq!(state["total"], 3);
}

pub async fn a_refusal_that_loses_its_key_answers_what_the_key_holds<B: Backend>(b: &B) {
    let w = World::new(b);
    let o = id();
    let (a, flaky) = w.flaky_with(pays(&w, o), "a");
    let other = w.engine("b");
    // The recurring payment is refused, but before it records the refusal
    // for its period another writer places the order and pays it under that
    // key.
    let key = recurring_key("shop.pay", crate::START.0 / 1000);
    flaky.race_on(
        |u| appends(u, "RecurringRan") && !appends(u, "OrderPaid"),
        Box::pin(async move {
            place_as(&other, o, 100).await;
            let mut rival = sub("order.pay", json!({ "charge": "cash", "order": o }));
            rival.key = key;
            other.submit(rival).await.unwrap();
        }),
    );
    a.settle().await.unwrap();
    let kept = w.store.answer(key).await.unwrap().unwrap();
    assert!(matches!(kept.result, AnswerResult::Applied(_)), "{kept:?}");
    assert_eq!(count(&a, o, "OrderPaid").await, 1);
    let ran = a.history(&recurring_stream(key)).await.unwrap();
    assert_eq!(ran.len(), 1);
    assert_eq!(ran[0].data["ok"], true, "{ran:?}");
}

pub async fn a_recurring_run_another_runner_recorded_first_runs_once<B: Backend>(b: &B) {
    for placed in [true, false] {
        let w = World::new(b);
        let o = id();
        let (a, flaky) = w.flaky_with(pays(&w, o), "a");
        let other = w.engine_with(pays(&w, o), "b");
        if placed {
            place_as(&a, o, 1).await;
        }
        // Before the run commits, another runner runs the period and records it.
        let key = recurring_key("shop.pay", crate::START.0 / 1000);
        flaky.race_on(
            move |u| u.appends.iter().any(|a| a.stream == recurring_stream(key)),
            Box::pin(async move {
                other.settle().await.unwrap();
            }),
        );
        a.settle().await.unwrap();
        let ran = a.history(&recurring_stream(key)).await.unwrap();
        assert_eq!(kinds(&ran), ["RecurringRan"], "placed {placed}");
        assert_eq!(count(&a, o, "OrderPaid").await, usize::from(placed));
    }
}

pub async fn a_plan_records_nothing<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let o = id();
    let planned = e
        .plan("order.place", json!({ "order": o, "total": 5 }), ann())
        .await
        .unwrap();
    assert_eq!(
        planned.iter().map(|p| p.kind.as_str()).collect::<Vec<_>>(),
        ["OrderPlaced", "CommandScheduled"]
    );
    assert!(e.history(&order(o)).await.unwrap().is_empty());
    assert_eq!(status(&e, o).await, "");
}

pub async fn params_that_do_not_serialize_are_refused_with_their_cause<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let o = id();
    let planned = e.plan("order.place", unwritable::Unwritable, ann()).await;
    let submitted = Submission::new("order.place", unwritable::Unwritable, id(), ann());
    for refusal in [planned.map(|_| ()), submitted.map(|_| ())] {
        match refusal {
            Err(Error::Rejected(r)) => {
                assert_eq!(r.code, codes::INVALID_PARAMS);
                assert!(r.message.contains("unwritable params"), "{}", r.message);
            }
            other => panic!("expected invalid_params, got {other:?}"),
        }
    }
    assert!(e.history(&order(o)).await.unwrap().is_empty());
}

pub async fn code_that_hands_values_that_do_not_serialize_is_told_why<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine_with(
        factum::Model::new()
            .command::<unwritable::PayUnwritably>()
            .process::<unwritable::StepUnwritably>()
            .process::<unwritable::CompleteUnwritably>(),
        "a",
    );
    let o = id();
    let scheduled = e
        .submit(sub("order.pay_unwritably", json!({ "order": o })))
        .await;
    match scheduled {
        Err(Error::Fault(why)) => assert!(why.contains("unwritable params"), "{why}"),
        other => panic!("expected a fault, got {other:?}"),
    }
    assert!(e.history(&order(o)).await.unwrap().is_empty());
    for name in ["step_unwritably", "complete_unwritably"] {
        let p = start(&e, name, o).await;
        e.settle().await.unwrap();
        match finished(&e, p).await {
            Some(Finished::Stuck(why)) => assert!(why.contains("unwritable params"), "{why}"),
            other => panic!("{name}: expected stuck, got {other:?}"),
        }
    }
}

pub async fn a_process_that_asks_for_a_step_again_is_stuck<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine_with(
        factum::Model::new()
            .command::<PayOrder>()
            .process::<AskAgain>(),
        "a",
    );
    let p = start(&e, "ask_again", id()).await;
    e.settle().await.unwrap();
    let view = e.process(p).await.unwrap();
    assert!(view.progress.outcome("pay").is_some(), "the step ran once");
    assert_eq!(
        view.finished,
        Some(Finished::Stuck(
            "next asked for step \"pay\" again after its outcome".into()
        ))
    );
}

pub async fn a_writer_that_read_an_old_version_decides_again<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let other = w.engine("b");
    let c = id();
    let rival = sub("counter.add", json!({ "counter": c, "n": 10 }));
    flaky.race_on(
        |u| appends(u, "Added"),
        Box::pin(async move {
            other.submit(rival).await.unwrap();
        }),
    );
    a.submit(sub("counter.add", json!({ "counter": c, "n": 1 })))
        .await
        .unwrap();
    let e = w.engine("c");
    assert_eq!(
        e.state(&StreamId::new("counter", c)).await.unwrap()["total"],
        11
    );
    let versions: Vec<_> = e
        .history(&StreamId::new("counter", c))
        .await
        .unwrap()
        .iter()
        .map(|ev| ev.version)
        .collect();
    assert_eq!(versions, [Version(1), Version(2)]);
}

/// The give-up fault of a writer that lost every race, from `result` or
/// from the tick that set it aside.
fn gave_up(error: impl std::fmt::Display) {
    let error = error.to_string();
    assert!(error.contains("gave up after losing 1000 races"), "{error}");
}

/// A writer that never gives up hangs here; this fails it instead.
async fn within_10s<T>(what: &str, f: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(10), f)
        .await
        .unwrap_or_else(|_| panic!("{what} kept deciding again past the bound"))
}

pub async fn a_writer_that_loses_every_race_gives_up<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");

    // A command.
    let c = id();
    flaky.lose_every(|u| appends(u, "Added"));
    let add = sub("counter.add", json!({ "counter": c, "n": 1 }));
    match within_10s("submit", a.submit(add)).await {
        Err(e @ Error::Fault(_)) => gave_up(e),
        other => panic!("expected a give-up fault, got {other:?}"),
    }

    // A process's advance: the tick sets the process aside and goes on.
    let (_, p) = checkout(&a, 500).await;
    flaky.lose_every(|u| appends(u, "StepRecorded") || appends(u, "StepRequested"));
    let tick = within_10s("advance", a.tick()).await.unwrap();
    let fault = tick
        .faults
        .iter()
        .find(|f| f.item == format!("process/{p}"))
        .unwrap_or_else(|| panic!("no fault for process/{p}: {tick:?}"));
    gave_up(&fault.error);

    // A step's answer.
    flaky.lose_every(|_| false);
    let (_, p) = fulfilling(&a).await;
    let task = a.claim_task("pack", "w1", 10_000).await.unwrap().unwrap();
    flaky.lose_every(|u| records_step(u, "pack"));
    let answer = a.finish_task(&task, Ok(json!({ "box": 1 })), "w1");
    match within_10s("answer", answer).await {
        Err(e @ Error::Fault(_)) => gave_up(e),
        other => panic!("expected a give-up fault, got {other:?}"),
    }
    assert_eq!(a.process(p).await.unwrap().progress.outcome("pack"), None);
}

pub async fn an_ended_stream_refuses_every_command<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    // Ended by its last event, and by a command that schedules after it.
    for ending in ["order.close", "order.close_and_remind"] {
        let o = place(&e, 5).await;
        pay(&e, o).await;
        e.submit(sub(ending, json!({ "order": o }))).await.unwrap();
        if ending == "order.close_and_remind" {
            assert_eq!(
                kinds(&e.history(&order(o)).await.unwrap()).last(),
                Some(&"CommandScheduled")
            );
        }
        assert_eq!(
            refused(e.submit(sub("order.close", json!({ "order": o }))).await),
            "ended",
            "{ending}"
        );
        assert_eq!(
            refused(
                e.submit(sub("order.cancel", json!({ "order": o, "reason": "x" })))
                    .await
            ),
            "ended",
            "{ending}"
        );
        assert_eq!(status(&e, o).await, "closed", "{ending}");
    }
}

// ---- schedules ----

pub async fn a_scheduled_command_runs_once_when_due<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, bb) = (w.engine("a"), w.engine("b"));
    let o = place(&a, 5).await;
    a.settle().await.unwrap();
    assert_eq!(status(&a, o).await, "placed");
    w.advance(EXPIRES_MS);
    a.settle().await.unwrap();
    bb.settle().await.unwrap();
    a.settle().await.unwrap();
    assert_eq!(status(&a, o).await, "cancelled");
    assert_eq!(count(&a, o, "OrderCancelled").await, 1);
    // Its key answers what it wrote, not the ScheduleRan recorded beside.
    let scheduled = a.history(&order(o)).await.unwrap();
    let scheduled = scheduled.iter().find(|ev| ev.kind == "CommandScheduled");
    let key = schedule_key(scheduled.unwrap().id);
    let again = Submission::new("order.expire", json!({ "order": o }), key, ann()).unwrap();
    let again = a.submit(again).await.unwrap();
    assert!(again.replayed);
    assert_eq!(kinds(&again.events), ["OrderCancelled"]);
}

pub async fn a_recurring_command_runs_once_per_period<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, bb) = (w.engine("a"), w.engine("b"));
    let tally = StreamId::new("counter", TALLY);
    a.settle().await.unwrap();
    bb.settle().await.unwrap();
    a.settle().await.unwrap();
    assert_eq!(a.state(&tally).await.unwrap()["total"], 1);
    w.advance(3_599_999);
    bb.settle().await.unwrap();
    assert_eq!(a.state(&tally).await.unwrap()["total"], 1);
    w.advance(1);
    bb.settle().await.unwrap();
    a.settle().await.unwrap();
    assert_eq!(a.state(&tally).await.unwrap()["total"], 2);
}

/// The shop, also paying order `o` by cash once a minute.
fn pays<B: Backend>(w: &World<'_, B>, o: Uuid) -> factum::Model {
    w.shop(OrderList::default()).recurring(Recurring {
        name: "shop.pay".into(),
        command: "order.pay".into(),
        params: json!({ "order": o, "charge": "cash" }),
        every_seconds: 60,
        offset_seconds: 0,
    })
}

// ---- processes and actions ----

pub async fn a_process_runs_to_completion<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (o, p) = checkout(&e, 500).await;
    e.settle().await.unwrap();
    let view = e.process(p).await.unwrap();
    assert!(
        matches!(view.finished, Some(Finished::Completed(_))),
        "{view:?}"
    );
    assert_eq!(status(&e, o).await, "paid");
    assert_eq!((w.payments.calls(), w.payments.charges()), (1, 1));
    // The charge was made under the step's key.
    assert!(
        w.payments
            .charged
            .lock()
            .unwrap()
            .contains_key(&step_key(p, "charge"))
    );
}

pub async fn a_refused_step_is_compensated<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (o, p) = checkout(&e, LIMIT + 1).await;
    e.settle().await.unwrap();
    assert_eq!(
        finished(&e, p).await,
        Some(Finished::Failed("declined".into()))
    );
    assert_eq!(status(&e, o).await, "cancelled");
}

/// The three outcomes a runner's command has, each on an order of its own:
/// the command, whether the order is placed first, and how its outcome
/// reads (`ok`, `rejected`) with the `OrderPaid` it leaves.
const OUTCOMES: [(&str, bool, bool, usize); 3] = [
    ("order.pay", true, true, 1),
    ("order.pay", false, false, 0),
    ("order.pay_when_placed", false, true, 0),
];

/// Whether `outcome` (a `Recorded` outcome, or `ScheduleRan`'s or
/// `RecurringRan`'s data) says the command applied.
fn applied(outcome: &Value) -> bool {
    outcome.get("ok").is_some_and(|ok| ok != &json!(false))
}

pub async fn a_step_whose_runner_dies_at_its_outcome_runs_once<B: Backend>(b: &B) {
    for (command, placed, ok, paid) in OUTCOMES {
        let w = World::new(b);
        let (a, flaky) = w.flaky("a");
        let o = if placed { place(&a, 5).await } else { id() };
        let p = id();
        let input = json!({ "order": o, "command": command });
        a.start("settle", p, input, ann()).await.unwrap();
        flaky.crash_on(|u| records_step(u, "run"));
        assert!(a.settle().await.is_err());
        assert_eq!(
            count(&a, o, "OrderPaid").await,
            0,
            "{command}: nothing landed"
        );

        let bb = w.engine("b");
        w.advance(Options::default().advance_lease_ms);
        bb.settle().await.unwrap();
        let view = bb.process(p).await.unwrap();
        let outcome = serde_json::to_value(view.progress.outcome("run")).unwrap();
        assert_eq!(applied(&outcome), ok, "{command}: {outcome}");
        assert!(view.finished.is_some(), "{command}");
        assert_eq!(count(&bb, o, "OrderPaid").await, paid, "{command}");
    }
}

pub async fn a_step_another_runner_recorded_first_runs_once<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let o = place(&a, 5).await;
    let p = id();
    let input = json!({ "order": o, "command": "order.pay" });
    a.start("settle", p, input, ann()).await.unwrap();
    // Just before a records the step's outcome, its lease runs out and
    // another runner takes the process over and runs it to its end.
    let bb = w.engine("b");
    let clock = w.clock.clone();
    flaky.race_on(
        |u| records_step(u, "run"),
        Box::pin(async move {
            clock.advance(Options::default().advance_lease_ms);
            bb.settle().await.unwrap();
        }),
    );
    a.settle().await.unwrap();
    assert_eq!(count(&a, o, "OrderPaid").await, 1, "paid once");
    let view = a.process(p).await.unwrap();
    let recorded = view.progress.outcome("run");
    assert!(matches!(recorded, Some(Outcome::Ok(_))), "{recorded:?}");
    assert_eq!(view.finished, Some(Finished::Completed(json!("done"))));
}

pub async fn a_schedule_whose_runner_dies_at_its_outcome_runs_once<B: Backend>(b: &B) {
    // Each order's schedule: `order.expire` of a placed order (cancels),
    // of a paid one (refused, its rejection recorded), and
    // `order.pay_when_placed` of an order never placed (writes nothing).
    let cases = [
        ("placed", true, 1, None),
        ("paid", false, 0, Some("not_placed")),
        ("later", true, 0, None),
    ];
    for (case, ok, cancelled, rejection) in cases {
        let w = World::new(b);
        let (a, flaky) = w.flaky("a");
        let o = if case == "later" {
            let o = id();
            let later = sub("order.pay_later", json!({ "order": o }));
            a.submit(later).await.unwrap();
            o
        } else {
            place(&a, 5).await
        };
        if case == "paid" {
            pay(&a, o).await;
        }
        a.settle().await.unwrap();
        w.advance(EXPIRES_MS);
        flaky.crash_on(|u| appends(u, "ScheduleRan"));
        assert!(a.settle().await.is_err(), "{case}");
        assert_eq!(
            count(&a, o, "OrderCancelled").await,
            0,
            "{case}: nothing landed"
        );

        let bb = w.engine("b");
        w.advance(Options::default().schedule_lease_ms);
        bb.settle().await.unwrap();
        a.settle().await.unwrap();
        w.advance(EXPIRES_MS);
        bb.settle().await.unwrap();
        a.settle().await.unwrap();
        let history = bb.history(&order(o)).await.unwrap();
        let scheduled = history.iter().find(|ev| ev.kind == "CommandScheduled");
        let ran = bb
            .history(&StreamId::new("schedule", scheduled.unwrap().id))
            .await
            .unwrap();
        assert_eq!(
            kinds(&ran),
            ["ScheduleRan"],
            "{case}: run once, not retried"
        );
        assert_eq!(applied(&ran[0].data), ok, "{case}: {}", ran[0].data);
        if let Some(code) = rejection {
            assert_eq!(ran[0].data["rejection"]["code"], code, "{case}");
        }
        assert_eq!(count(&bb, o, "OrderCancelled").await, cancelled, "{case}");
        assert_eq!(
            count(&bb, o, "OrderPaid").await,
            usize::from(case == "paid")
        );
    }
}

pub async fn a_recurring_run_whose_runner_dies_at_its_outcome_runs_once_per_period<B: Backend>(
    b: &B,
) {
    for (command, placed, ok, paid) in OUTCOMES {
        let w = World::new(b);
        let o = id();
        let model = w.shop(OrderList::default()).recurring(Recurring {
            name: "shop.settle".into(),
            command: command.into(),
            params: json!({ "order": o, "charge": "cash" }),
            every_seconds: 60,
            offset_seconds: 0,
        });
        let (a, flaky) = w.flaky_with(model, "a");
        if placed {
            place_as(&a, o, 1).await;
        }
        let key = recurring_key("shop.settle", crate::START.0 / 1000);
        flaky.crash_on(move |u| u.appends.iter().any(|a| a.stream == recurring_stream(key)));
        assert!(a.settle().await.is_err(), "{command}");
        assert_eq!(
            count(&a, o, "OrderPaid").await,
            0,
            "{command}: nothing landed"
        );

        a.settle().await.unwrap();
        // Placed now, the order is not paid again this period.
        if !placed {
            place_as(&a, o, 1).await;
        }
        for _ in 0..3 {
            w.advance(10_000);
            a.settle().await.unwrap();
        }
        let ran = a.history(&recurring_stream(key)).await.unwrap();
        assert_eq!(kinds(&ran), ["RecurringRan"], "{command}");
        assert_eq!(applied(&ran[0].data), ok, "{command}: {}", ran[0].data);
        assert_eq!(count(&a, o, "OrderPaid").await, paid, "{command}");
        // The next period runs it again, on the order placed now: paid once.
        w.advance(30_000);
        a.settle().await.unwrap();
        a.settle().await.unwrap();
        assert_eq!(status(&a, o).await, "paid", "{command}: next period");
        assert_eq!(count(&a, o, "OrderPaid").await, 1, "{command}: next period");
    }
}

pub async fn a_call_whose_answer_was_lost_is_made_again_and_done_once<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let (o, p) = checkout(&a, 500).await;
    flaky.crash_on(|u| records_step(u, "charge"));
    assert!(a.settle().await.is_err());
    assert_eq!(w.payments.calls(), 1);

    let bb = w.engine("b");
    bb.settle().await.unwrap();
    assert_eq!(
        w.payments.calls(),
        1,
        "a's delivery holds its lease until the call's timeout"
    );
    w.advance(30_000);
    bb.settle().await.unwrap();
    assert!(completed(&bb, p).await);
    assert_eq!((w.payments.calls(), w.payments.charges()), (2, 1));
    assert_eq!(status(&bb, o).await, "paid");
}

pub async fn an_at_most_once_call_whose_answer_was_lost_ends_unknown<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let p = start(&a, "receipt", id()).await;
    flaky.crash_on(|u| records_step(u, "print"));
    assert!(a.settle().await.is_err());
    w.advance(30_000);
    let bb = w.engine("b");
    bb.settle().await.unwrap();
    let view = bb.process(p).await.unwrap();
    assert_eq!(
        view.progress.outcome("print"),
        Some(&Outcome::Unknown(
            "its lease ran out on attempt 1; done at most once, it is not tried again".into()
        ))
    );
    assert!(matches!(view.finished, Some(Finished::Stuck(_))));
    assert_eq!(w.printer.printed.load(Ordering::SeqCst), 1);
}

pub async fn a_call_whose_lease_runs_out_on_every_attempt_ends_unknown<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let (o, p) = checkout(&a, 500).await;
    for attempt in 1..=3 {
        // Every answer of a charge is lost, as when each call outlives the
        // action's timeout; only its end without a call is recorded.
        flaky.crash_on(|u| records_step(u, "charge"));
        assert!(a.settle().await.is_err());
        assert_eq!(w.payments.calls(), attempt);
        w.advance(30_000);
    }
    a.settle().await.unwrap();
    assert_eq!(
        w.payments.calls(),
        3,
        "a call taken over after its declared attempts is not made again"
    );
    assert_eq!(
        a.process(p).await.unwrap().progress.outcome("charge"),
        Some(&Outcome::Unknown(
            "its lease ran out on attempt 3 of 3, the last".into()
        )),
        "the last attempt may have charged: not known, not failed"
    );
    assert_eq!(
        (status(&a, o).await, w.payments.charges()),
        ("paid".into(), 1),
        "checkout asks the payment system, finds the charge and pays"
    );
    // A last attempt that answers an error ends `Failed`: see
    // a_call_that_fails_for_now_is_tried_again_then_given_up.
}

pub async fn a_call_that_fails_for_now_is_tried_again_then_given_up<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    w.payments.busy.store(2, Ordering::SeqCst);
    let (_, p) = checkout(&e, 500).await;
    e.settle().await.unwrap();
    assert_eq!(w.payments.calls(), 1);
    w.advance(999);
    e.settle().await.unwrap();
    assert_eq!(w.payments.calls(), 1, "the first retry waits a second");
    w.advance(1);
    assert_eq!(
        e.tick().await.unwrap().done,
        1,
        "a tick that only tries the call again counts that call"
    );
    e.settle().await.unwrap();
    assert_eq!(w.payments.calls(), 2);
    w.advance(2_000);
    e.settle().await.unwrap();
    assert_eq!(w.payments.calls(), 3);
    assert!(completed(&e, p).await);

    w.payments.busy.store(3, Ordering::SeqCst);
    let (o, p) = checkout(&e, 500).await;
    for wait in [0, 1_000, 2_000] {
        w.advance(wait);
        e.settle().await.unwrap();
    }
    assert_eq!(w.payments.calls(), 6);
    assert_eq!(
        e.process(p).await.unwrap().progress.outcome("charge"),
        Some(&Outcome::Failed("busy".into()))
    );
    assert!(matches!(finished(&e, p).await, Some(Finished::Failed(_))));
    assert_eq!(status(&e, o).await, "placed");
}

pub async fn a_retry_whose_lease_ran_out_meanwhile_changes_nothing<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    w.payments.busy.store(2, Ordering::SeqCst);
    // Just before a lets the busy charge go to be tried again, its lease runs
    // out and b takes the charge, which is busy again: b lets it go, due two
    // seconds on.
    let (other, clock) = (w.engine("b"), w.clock.clone());
    flaky.race_on(
        |u| {
            u.appends.is_empty()
                && u.work.iter().any(|c| {
                    matches!(
                        c,
                        WorkChange::Release {
                            kind: WorkKind::Action,
                            ..
                        }
                    )
                })
        },
        Box::pin(async move {
            clock.advance(30_000);
            other.tick().await.unwrap();
        }),
    );
    let (_, p) = checkout(&a, 500).await;
    a.settle().await.unwrap();
    assert_eq!(
        w.payments.calls(),
        2,
        "a's release under the lease it lost does not make the charge due"
    );
    w.advance(2_000);
    a.settle().await.unwrap();
    assert_eq!(w.payments.calls(), 3);
    assert!(completed(&a, p).await);
}

pub async fn a_call_whose_lease_was_taken_over_is_not_made<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    // a claims both charges at once. While it records the first, both
    // leases run out and b takes both charges and makes them.
    let (other, clock) = (w.engine("b"), w.clock.clone());
    flaky.race_on(
        |u| records_step(u, "charge"),
        Box::pin(async move {
            clock.advance(30_000);
            other.tick().await.unwrap();
        }),
    );
    let (o1, p1) = checkout(&a, 500).await;
    let (o2, p2) = checkout(&a, 600).await;
    a.settle().await.unwrap();
    assert_eq!(
        w.payments.calls(),
        3,
        "a does not make its second call, under a lease b took over"
    );
    for (o, p) in [(o1, p1), (o2, p2)] {
        assert!(completed(&a, p).await);
        assert_eq!(count(&a, o, "OrderPaid").await, 1);
    }
}

pub async fn two_runners_take_each_step_once<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, bb) = (w.engine("a"), w.engine("b"));
    let mut runs = Vec::new();
    for _ in 0..5 {
        runs.push(checkout(&a, 100).await);
    }
    for _ in 0..10 {
        let (x, y) = tokio::join!(a.tick(), bb.tick());
        x.unwrap();
        y.unwrap();
    }
    for (o, p) in runs {
        assert!(completed(&a, p).await);
        assert_eq!(count(&a, o, "OrderPaid").await, 1);
    }
    assert_eq!((w.payments.calls(), w.payments.charges()), (5, 5));
}

pub async fn a_runner_that_dies_loses_its_process_to_another<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let (_, p) = checkout(&a, 100).await;
    flaky.crash_on(|u| appends(u, "StepRequested"));
    assert!(a.tick().await.is_err());
    let bb = w.engine("b");
    bb.settle().await.unwrap();
    assert!(
        bb.process(p).await.unwrap().pending.is_none(),
        "nobody advanced it while a's lease held"
    );
    w.advance(Options::default().advance_lease_ms);
    bb.settle().await.unwrap();
    assert!(completed(&bb, p).await);
}

pub async fn starting_a_process_again<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (o, p) = checkout(&e, 100).await;
    let input = json!({ "order": o, "total": 100 });
    e.start("checkout", p, input.clone(), ann()).await.unwrap();
    assert_eq!(
        refused(
            e.start("checkout", p, json!({ "order": o, "total": 1 }), ann())
                .await
        ),
        "key_reused"
    );
    e.settle().await.unwrap();
    assert_eq!(refused(e.start("checkout", p, input, ann()).await), "ended");
    assert_eq!(w.payments.calls(), 1);
}

pub async fn a_process_never_started_is_unknown<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (_, p) = checkout(&e, 100).await;
    assert_eq!(refused(e.process(id()).await), "unknown");
    assert_eq!(e.process(p).await.unwrap().name, "checkout");
}

pub async fn a_process_starts_once_on_the_event_it_starts_on<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, bb) = (w.engine("a"), w.engine("b"));
    let (_, p) = fulfilling(&a).await;
    bb.settle().await.unwrap();
    a.settle().await.unwrap();
    let view = a.process(p).await.unwrap();
    assert_eq!(view.name, "fulfil");
    assert_eq!(view.input["type"], "OrderPaid");
    assert!(a.claim_task("pack", "w1", 10_000).await.unwrap().is_some());
    assert!(
        a.claim_task("pack", "w2", 10_000).await.unwrap().is_none(),
        "one start, one task"
    );
}

// ---- tasks ----

pub async fn a_worker_claims_heartbeats_and_finishes_a_task<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (o, p) = fulfilling(&e).await;
    let task = e.claim_task("pack", "w1", 10_000).await.unwrap().unwrap();
    assert_eq!((task.input["order"].clone(), task.attempt), (json!(o), 1));
    w.advance(9_000);
    e.heartbeat(&task, 10_000).await.unwrap();
    w.advance(9_000);
    e.finish_task(&task, Ok(json!({ "box": 1 })), "w1")
        .await
        .unwrap();
    e.settle().await.unwrap();
    assert_eq!(
        finished(&e, p).await,
        Some(Finished::Completed(json!({ "box": 1 })))
    );
}

pub async fn a_failed_attempt_is_tried_again<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (_, p) = fulfilling(&e).await;
    let first = e.claim_task("pack", "w1", 10_000).await.unwrap().unwrap();
    e.finish_task(&first, Err("jammed".into()), "w1")
        .await
        .unwrap();
    assert!(
        e.claim_task("pack", "w2", 10_000).await.unwrap().is_none(),
        "it waits out its backoff"
    );
    w.advance(1_000);
    let second = e.claim_task("pack", "w2", 10_000).await.unwrap().unwrap();
    assert_eq!(second.attempt, 2);
    e.finish_task(&second, Err("jammed again".into()), "w2")
        .await
        .unwrap();
    e.settle().await.unwrap();
    assert_eq!(
        e.process(p).await.unwrap().progress.outcome("pack"),
        Some(&Outcome::Failed("jammed again".into()))
    );
}

pub async fn what_failed_together_comes_back_spread_by_its_jitter<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine_with(
        factum::Model::new()
            .command::<crate::domain::PlaceOrder>()
            .command::<crate::domain::PayOrder>()
            .process::<crate::domain::FulfilProcess>()
            .task(factum::TaskType {
                retry: factum::RetryPolicy {
                    attempts: 2,
                    backoff_ms: 1_000,
                    jitter_percent: 50,
                    ..factum::RetryPolicy::default()
                },
                ..factum::TaskType::new("pack")
            }),
        "a",
    );
    const N: usize = 8;
    for _ in 0..N {
        fulfilling(&e).await;
    }
    for _ in 0..N {
        let t = e.claim_task("pack", "w1", 60_000).await.unwrap().unwrap();
        e.finish_task(&t, Err("jammed".into()), "w1").await.unwrap();
    }
    // A second's backoff, spread by half of it: each comes back within
    // 500..=1_500 ms, and not all at once.
    w.advance(499);
    assert!(
        e.claim_task("pack", "w2", 60_000).await.unwrap().is_none(),
        "none comes back sooner than its backoff less half"
    );
    let mut back_at = Vec::new();
    for at in (500..=1_500).step_by(100) {
        w.advance(if at == 500 { 1 } else { 100 });
        while let Some(t) = e.claim_task("pack", "w2", 60_000).await.unwrap() {
            assert_eq!(t.attempt, 2);
            back_at.push(at);
        }
    }
    assert_eq!(back_at.len(), N, "each is back by its backoff plus half");
    back_at.dedup();
    assert!(
        back_at.len() > 1,
        "what failed together does not come back together: {back_at:?}"
    );
}

pub async fn a_result_whose_lease_ran_out_meanwhile_is_refused<B: Backend>(b: &B) {
    let w = World::new(b);
    let (e, flaky) = w.flaky("a");
    let (_, p) = fulfilling(&e).await;
    let late = e.claim_task("pack", "w1", 10_000).await.unwrap().unwrap();
    // While w1 reports, its lease runs out and w2 takes the task.
    let (other, clock) = (w.engine("b"), w.clock.clone());
    flaky.race_on(
        move |u| records_step(u, "pack"),
        Box::pin(async move {
            clock.advance(10_000);
            other
                .claim_task("pack", "w2", 10_000)
                .await
                .unwrap()
                .unwrap();
        }),
    );
    assert_eq!(
        refused(e.finish_task(&late, Ok(json!("w1's")), "w1").await),
        "lease_lost"
    );
    let taken = e.claim_task("pack", "w3", 10_000).await.unwrap();
    assert!(taken.is_none(), "w2 holds it");
    assert_eq!(finished(&e, p).await, None);
}

pub async fn a_wake_while_a_runner_holds_the_process_is_not_lost<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let p = start(&a, "label", id()).await;
    a.tick().await.unwrap();
    assert_eq!(
        a.process(p).await.unwrap().pending.map(|(k, _)| k),
        Some("pack".into())
    );
    // a holds the process again and finds it waiting; just before it lets
    // go, a worker finishes the task it waits for.
    let worker = w.engine("worker");
    flaky.race_on(
        |u| {
            u.appends.iter().all(|a| a.events.is_empty())
                && u.work
                    .iter()
                    .any(|c| matches!(c, factum_core::WorkChange::Release { .. }))
        },
        Box::pin(async move {
            let task = worker
                .claim_task("pack", "w", 10_000)
                .await
                .unwrap()
                .unwrap();
            worker
                .finish_task(&task, Ok(json!("packed")), "w")
                .await
                .unwrap();
        }),
    );
    a.settle().await.unwrap();
    assert_eq!(
        finished(&a, p).await,
        Some(Finished::Completed(json!("packed")))
    );
}

/// Whether the task's row, as the store keeps it, was taken over.
async fn taken_over<S: Store>(e: &Engine<S>, task: Uuid) -> bool {
    e.store()
        .work(WorkKind::Task, task)
        .await
        .unwrap()
        .expect("the task is pending")
        .taken_over
}

pub async fn a_task_whose_lease_ran_out_is_taken_over<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (_, p) = fulfilling(&e).await;
    let first = e.claim_task("pack", "w1", 10_000).await.unwrap().unwrap();
    assert!(!taken_over(&e, first.id).await);
    w.advance(10_000);
    assert_eq!(
        refused(e.heartbeat(&first, 10_000).await),
        "lease_lost",
        "a lease that ran out is not renewed, taken over or not"
    );
    let second = e.claim_task("pack", "w2", 10_000).await.unwrap().unwrap();
    assert_eq!(second.attempt, 2);
    assert!(
        taken_over(&e, second.id).await,
        "the row reads as taken over while the claim that took it holds it"
    );
    assert_eq!(refused(e.heartbeat(&first, 10_000).await), "lease_lost");
    assert_eq!(
        refused(e.finish_task(&first, Ok(json!("late")), "w1").await),
        "lease_lost"
    );
    e.finish_task(&second, Ok(json!("packed")), "w2")
        .await
        .unwrap();
    e.settle().await.unwrap();
    assert_eq!(
        finished(&e, p).await,
        Some(Finished::Completed(json!("packed")))
    );
}

pub async fn an_at_most_once_task_whose_lease_ran_out_ends_unknown<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let p = start(&e, "print", id()).await;
    e.settle().await.unwrap();
    e.claim_task("print", "w1", 5_000).await.unwrap().unwrap();
    w.advance(5_000);
    assert!(e.claim_task("print", "w2", 5_000).await.unwrap().is_none());
    e.settle().await.unwrap();
    let view = e.process(p).await.unwrap();
    assert!(matches!(
        view.progress.outcome("print"),
        Some(Outcome::Unknown(_))
    ));
    assert_eq!(view.finished, Some(Finished::Stuck("unknown".into())));
}

pub async fn a_heartbeat_never_holds_a_task_past_its_timeout<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    fulfilling(&e).await;
    let task = e.claim_task("pack", "w1", 50_000).await.unwrap().unwrap();
    w.advance(40_000);
    e.heartbeat(&task, 50_000).await.unwrap();
    w.advance(19_999);
    assert!(e.claim_task("pack", "w2", 10_000).await.unwrap().is_none());
    w.advance(1);
    assert!(
        e.claim_task("pack", "w2", 10_000).await.unwrap().is_some(),
        "the type's timeout is a minute"
    );
    assert_eq!(refused(e.heartbeat(&task, 50_000).await), "lease_lost");
}

pub async fn tasks_with_one_ordering_key_run_one_at_a_time_paced<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (o1, o2, o3) = (id(), id(), id());
    for (o, store) in [(o1, "tokyo"), (o2, "tokyo"), (o3, "osaka")] {
        e.start(
            "delivery",
            id(),
            json!({ "order": o, "store": store }),
            ann(),
        )
        .await
        .unwrap();
        e.settle().await.unwrap();
    }
    let first = e.claim_task("deliver", "w", 10_000).await.unwrap().unwrap();
    let other = e.claim_task("deliver", "w", 10_000).await.unwrap().unwrap();
    assert_eq!(
        (first.input["order"].clone(), other.input["order"].clone()),
        (json!(o1), json!(o3))
    );
    assert!(
        e.claim_task("deliver", "w", 10_000)
            .await
            .unwrap()
            .is_none(),
        "tokyo's second waits for its first"
    );
    e.finish_task(&first, Ok(json!("delivered")), "w")
        .await
        .unwrap();
    assert!(
        e.claim_task("deliver", "w", 10_000)
            .await
            .unwrap()
            .is_none(),
        "tokyo is paced"
    );
    w.advance(10_000);
    let second = e.claim_task("deliver", "w", 10_000).await.unwrap().unwrap();
    assert_eq!(second.input["order"], json!(o2));
}

pub async fn a_crash_between_a_tasks_answer_and_its_pace_loses_no_pace<B: Backend>(b: &B) {
    let w = World::new(b);
    let (e, flaky) = w.flaky("a");
    for o in [id(), id()] {
        e.start(
            "delivery",
            id(),
            json!({ "order": o, "store": "tokyo" }),
            ann(),
        )
        .await
        .unwrap();
        e.settle().await.unwrap();
    }
    let first = e.claim_task("deliver", "w", 10_000).await.unwrap().unwrap();
    flaky.crash_on(|u| u.work.iter().any(|c| matches!(c, WorkChange::Pace { .. })));
    assert!(
        e.finish_task(&first, Ok(json!("delivered")), "w")
            .await
            .is_err()
    );
    assert!(
        e.claim_task("deliver", "w", 10_000)
            .await
            .unwrap()
            .is_none(),
        "tokyo's second does not run unpaced"
    );
    e.finish_task(&first, Ok(json!("delivered")), "w")
        .await
        .unwrap();
    w.advance(9_999);
    assert!(
        e.claim_task("deliver", "w", 10_000)
            .await
            .unwrap()
            .is_none(),
        "tokyo is paced"
    );
    w.advance(1);
    assert!(
        e.claim_task("deliver", "w", 10_000)
            .await
            .unwrap()
            .is_some()
    );
}

pub async fn a_pace_is_never_cut_short_by_an_end_decided_earlier<B: Backend>(b: &B) {
    let w = World::new(b);
    let (e, flaky) = w.flaky("a");
    let mut deliveries = Vec::new();
    for _ in 0..3 {
        let p = id();
        let to = json!({ "order": id(), "store": "tokyo" });
        e.start("delivery", p, to, ann()).await.unwrap();
        e.settle().await.unwrap();
        deliveries.push(p);
    }
    e.claim_task("deliver", "w1", 10_000)
        .await
        .unwrap()
        .unwrap();
    w.advance(10_000);
    // w2 takes the first over and ends it Unknown, as of now; before that
    // is recorded, ten seconds pass and the second is cancelled.
    let (other, clock) = (w.engine("b"), w.clock.clone());
    let second = step_key(deliveries[1], "deliver");
    flaky.race_on(
        |u| records_step(u, "deliver"),
        Box::pin(async move {
            clock.advance(10_000);
            other.cancel_task(second, ann()).await.unwrap();
        }),
    );
    for wait in [9_999, 1] {
        let early = e.claim_task("deliver", "w2", 10_000).await.unwrap();
        assert!(early.is_none(), "the cancelled task's end paces tokyo");
        w.advance(wait);
    }
    let third = e.claim_task("deliver", "w2", 10_000).await.unwrap();
    assert_eq!(third.unwrap().process, Some(deliveries[2]));
}

pub async fn a_cancelled_task_ends_its_step_cancelled<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (_, p) = fulfilling(&e).await;
    e.cancel_task(step_key(p, "pack"), ann()).await.unwrap();
    e.settle().await.unwrap();
    assert_eq!(
        e.process(p).await.unwrap().progress.outcome("pack"),
        Some(&Outcome::Cancelled)
    );
    assert_eq!(
        finished(&e, p).await,
        Some(Finished::Failed("cancelled".into()))
    );
    assert!(e.claim_task("pack", "w", 10_000).await.unwrap().is_none());
}

// ---- waits ----

pub async fn a_wait_ends_when_its_event_arrives<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let o = place(&e, 5).await;
    pay(&e, o).await;
    let p = start(&e, "pickup", o).await;
    e.settle().await.unwrap();
    assert_eq!(
        e.process(p).await.unwrap().pending.map(|(k, _)| k),
        Some("closed".into())
    );
    let closed = close(&e, o).await;
    e.settle().await.unwrap();
    assert_eq!(
        finished(&e, p).await,
        Some(Finished::Completed(json!(closed.id)))
    );
}

pub async fn a_wait_for_an_event_already_recorded_ends_at_once<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let o = place(&e, 5).await;
    pay(&e, o).await;
    close(&e, o).await;
    let p = start(&e, "pickup", o).await;
    e.settle().await.unwrap();
    assert!(completed(&e, p).await);
}

/// The event lands, and is dispatched, after the runner looked for it and
/// before its wait row exists: the wait still ends.
pub async fn a_wait_for_an_event_recorded_while_it_is_requested_ends<B: Backend>(b: &B) {
    let w = World::new(b);
    let (a, flaky) = w.flaky("a");
    let other = w.engine("b");
    let o = place(&a, 5).await;
    pay(&a, o).await;
    flaky.race_on(
        |u| appends(u, "StepRequested"),
        Box::pin(async move {
            close(&other, o).await;
            other.settle().await.unwrap();
        }),
    );
    let p = start(&a, "pickup", o).await;
    a.settle().await.unwrap();
    assert!(completed(&a, p).await);
}

pub async fn a_wait_times_out<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let o = place(&e, 5).await;
    let p = start(&e, "pickup", o).await;
    e.settle().await.unwrap();
    w.advance(PICKUP_MS - 1);
    e.settle().await.unwrap();
    assert_eq!(finished(&e, p).await, None);
    w.advance(1);
    e.settle().await.unwrap();
    assert_eq!(
        e.process(p).await.unwrap().progress.outcome("closed"),
        Some(&Outcome::TimedOut)
    );
    assert_eq!(
        finished(&e, p).await,
        Some(Finished::Failed("not picked up".into()))
    );
}

// ---- work rows as stores keep them ----

/// Puts `row` in place of the row of its kind and id, as it was written.
async fn rewrite<S: Store>(store: &S, row: Work) {
    let unit = Unit {
        work: vec![
            WorkChange::Done {
                kind: row.kind,
                id: row.id,
            },
            WorkChange::Put(row),
        ],
        ..Unit::default()
    };
    store.commit(unit).await.unwrap();
}

/// A checkout whose charge is pending, its row's payload set to `payload`.
async fn charge_stored_as<B: Backend>(w: &World<'_, B>, payload: Value) -> (Engine<B::S>, Uuid) {
    let e = w.engine("a");
    w.payments.busy.store(1, Ordering::SeqCst);
    let (_, p) = checkout(&e, 500).await;
    e.settle().await.unwrap();
    let mut row = w
        .store
        .work(WorkKind::Action, step_key(p, "charge"))
        .await
        .unwrap()
        .expect("the charge is pending");
    row.payload = payload;
    rewrite(&*w.store, Work { lease: None, ..row }).await;
    w.advance(60_000);
    (e, p)
}

/// A pickup whose wait is pending, its row changed by `change`.
async fn wait_stored_as<B: Backend>(
    w: &World<'_, B>,
    change: impl FnOnce(&mut Work),
) -> (Engine<B::S>, Uuid, Uuid) {
    let e = w.engine("a");
    let o = place(&e, 5).await;
    pay(&e, o).await;
    let p = start(&e, "pickup", o).await;
    e.settle().await.unwrap();
    let mut row = w
        .store
        .work(WorkKind::Await, step_key(p, "closed"))
        .await
        .unwrap()
        .expect("the wait is pending");
    change(&mut row);
    rewrite(&*w.store, row).await;
    close(&e, o).await;
    (e, p, o)
}

pub async fn work_rows_in_the_stored_shape_still_run<B: Backend>(b: &B) {
    let w = World::new(b);
    let (e, p) = charge_stored_as(
        &w,
        json!({ "params": { "amount": 500 }, "at_most_once": false }),
    )
    .await;
    e.settle().await.unwrap();
    assert!(completed(&e, p).await);
    assert_eq!(w.payments.charges(), 1);

    let w = World::new(b);
    let (e, p, _) = wait_stored_as(&w, |row| row.payload = json!({ "event": "OrderClosed" })).await;
    e.settle().await.unwrap();
    assert!(completed(&e, p).await);
}

fn fault<T: std::fmt::Debug>(result: Result<T, factum::Error>) {
    assert!(
        matches!(result, Err(factum::Error::Fault(_))),
        "expected a fault, got {result:?}"
    );
}

pub async fn a_work_row_that_does_not_decode_is_a_fault<B: Backend>(b: &B) {
    for payload in [
        json!({ "params": { "amount": 500 } }),
        json!({ "params": { "amount": 500 }, "at_most_once": "no" }),
        json!({ "at_most_once": false }),
    ] {
        let w = World::new(b);
        let (e, _) = charge_stored_as(&w, payload).await;
        fault(e.settle().await);
    }
    let w = World::new(b);
    let (e, _, _) = wait_stored_as(&w, |row| row.payload = json!({ "kind": "OrderClosed" })).await;
    fault(e.settle().await);
    let w = World::new(b);
    let (e, _, _) = wait_stored_as(&w, |row| row.process = None).await;
    fault(e.settle().await);
}

// ---- faults in one item ----

/// A model `build` declares, with the shop's task types.
fn with_tasks(build: impl FnOnce(factum::Model) -> factum::Model) -> factum::Model {
    crate::domain::task_types()
        .into_iter()
        .fold(build(factum::Model::new()), |m, t| m.task(t))
}

fn pending(view: factum::ProcessView) -> Option<String> {
    view.pending.map(|(key, _)| key)
}

pub async fn an_event_that_cannot_be_dispatched_stops_nothing_else<B: Backend>(b: &B) {
    let w = World::new(b);
    // A rolling deploy: the new code records orders in a shape the old
    // runner's upcast refuses.
    let new = w.engine("new");
    let old = w.engine_with(
        with_tasks(|m| {
            m.command::<crate::domain::old::OldPlace>()
                .command::<crate::domain::AddCounter>()
                .process::<crate::domain::FulfilProcess>()
                .process::<crate::domain::LabelProcess>()
        }),
        "old",
    );
    let newer = place(&new, 1).await;
    let o = id();
    place_as(&old, o, 2).await;
    pay(&new, o).await;
    let label = start(&old, "label", o).await;

    let tick = old.tick().await.unwrap();
    let bad = new.history(&order(newer)).await.unwrap()[0].id;
    assert_eq!(
        tick.faults
            .iter()
            .map(|f| f.item.clone())
            .collect::<Vec<_>>(),
        vec![format!("event {bad}")]
    );
    let history = new.history(&order(o)).await.unwrap();
    let paid = history.iter().find(|e| e.kind == "OrderPaid").unwrap().id;
    let fulfil = old.process(start_key(paid, "fulfil")).await.unwrap();
    assert_eq!(pending(fulfil).as_deref(), Some("pack"), "a later event");
    assert_eq!(
        pending(old.process(label).await.unwrap()).as_deref(),
        Some("pack"),
        "a process advanced in the same tick"
    );

    let dead = old.dead_letters(factum::DISPATCH).await.unwrap();
    assert_eq!(dead.iter().map(|d| d.event).collect::<Vec<_>>(), vec![bad]);
    assert_eq!(old.tick().await.unwrap().faults, Vec::new(), "parked");
    assert!(
        !old.retry_dead_letter(factum::DISPATCH, bad).await.unwrap(),
        "the old code fails again"
    );
    assert!(new.retry_dead_letter(factum::DISPATCH, bad).await.unwrap());
    assert!(new.dead_letters(factum::DISPATCH).await.unwrap().is_empty());
}

pub async fn a_process_that_faults_stops_no_other<B: Backend>(b: &B) {
    let w = World::new(b);
    let buggy = w.engine_with(
        with_tasks(|m| {
            m.command::<crate::domain::unreadable::AddUnreadable>()
                .process::<crate::domain::LabelProcess>()
                .process::<crate::domain::PrintProcess>()
        }),
        "buggy",
    );
    let label = start(&buggy, "label", id()).await;
    w.advance(1);
    let print = start(&buggy, "print", id()).await;

    let tick = buggy.tick().await.unwrap();
    assert_eq!(
        tick.faults
            .iter()
            .map(|f| f.item.clone())
            .collect::<Vec<_>>(),
        vec![format!("process/{label}")]
    );
    assert_eq!(
        pending(buggy.process(print).await.unwrap()).as_deref(),
        Some("print")
    );
    assert_eq!(pending(buggy.process(label).await.unwrap()), None);

    let fixed = w.engine("fixed");
    w.advance(Options::default().advance_lease_ms);
    fixed.settle().await.unwrap();
    assert_eq!(
        pending(fixed.process(label).await.unwrap()).as_deref(),
        Some("pack"),
        "tried again once its lease ran out"
    );
}

pub async fn a_process_its_model_no_longer_declares_ends_stuck<B: Backend>(b: &B) {
    let w = World::new(b);
    // A deploy that drops the label process while one is still running.
    let p = start(&w.engine("old"), "label", id()).await;
    let new = w.engine_with(with_tasks(|m| m), "new");
    new.settle().await.unwrap();
    assert_eq!(
        new.process(p).await.unwrap().finished,
        Some(Finished::Stuck("no process label declared".into()))
    );
}

pub async fn a_store_error_ends_the_tick_and_a_fault_does_not<B: Backend>(b: &B) {
    let mut made = Vec::new();
    for call in Call::ALL {
        let w = World::new(b);
        // An item that faults: a charge whose row does not decode.
        let (seed, p) = charge_stored_as(&w, json!({ "params": { "amount": 500 } })).await;
        // Work every loop has: new events, a process to advance.
        checkout(&seed, 100).await;
        let (a, flaky) = w.flaky("b");
        flaky.fail_on(call);
        let tick = a.tick().await;
        if !flaky.failed() {
            tick.unwrap();
            continue;
        }
        made.push(call);
        match tick {
            Err(Error::Store(e)) => assert_eq!(e, call.error(), "{call:?}"),
            other => panic!("a failed {call:?} must end the tick, got {other:?}"),
        }
        w.advance(30_000);
        let tick = a.tick().await.unwrap();
        let charge = format!("action payment.charge {}", step_key(p, "charge"));
        assert_eq!(
            tick.faults.iter().map(|f| &f.item).collect::<Vec<_>>(),
            vec![&charge],
            "after a failed {call:?}, the fault is set aside and the tick goes on"
        );
    }
    for call in [Call::ReadLog, Call::ReadStream, Call::Claim] {
        assert!(made.contains(&call), "a tick calls {call:?}");
    }

    // Dispatch is current, so the call that fails is the projection's own.
    let w = World::new(b);
    w.engine("a").settle().await.unwrap();
    let orders = OrderList {
        version: 2,
        ..OrderList::default()
    };
    let (v2, flaky) = w.flaky_with(w.shop(orders), "b");
    flaky.fail_on(Call::ResetProjection);
    match v2.tick().await {
        Err(Error::Store(e)) => assert_eq!(e, Call::ResetProjection.error()),
        other => panic!("a projection's store error must end the tick, got {other:?}"),
    }
}

pub async fn a_store_error_reaches_a_worker_as_it_is<B: Backend>(b: &B) {
    let mut made = Vec::new();
    for call in Call::ALL {
        let w = World::new(b);
        let (a, flaky) = w.flaky("a");
        fulfilling(&a).await;
        flaky.fail_on(call);
        let worked: Result<(), Error> = async {
            let task = a.claim_task("pack", "w1", 10_000).await?.expect("a pack");
            a.heartbeat(&task, 10_000).await?;
            a.dead_letters(factum::DISPATCH).await?;
            a.finish_task(&task, Ok(json!({ "box": 1 })), "w1").await
        }
        .await;
        if !flaky.failed() {
            worked.unwrap();
            continue;
        }
        made.push(call);
        match worked {
            Err(Error::Store(e)) => assert_eq!(e, call.error(), "{call:?}"),
            other => panic!("a failed {call:?} must reach the worker, got {other:?}"),
        }
    }
    for call in [Call::Claim, Call::Renew, Call::DeadLetters] {
        assert!(made.contains(&call), "a worker calls {call:?}");
    }
}

// ---- projections ----

pub async fn projection_rows_follow_the_log_and_rebuild_the_same<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let (o1, o2) = (place(&e, 500).await, place(&e, 700).await);
    pay(&e, o1).await;
    e.settle().await.unwrap();
    let rows = listed(&e).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(
        listing(&e, o1).await,
        Some(json!({ "status": "paid", "total": 500, "currency": "JPY" }))
    );
    assert_eq!(listing(&e, o2).await.unwrap()["status"], "placed");

    let rebuilt = w.engine_with(w.shop(OrderList::at_version(2)), "b");
    rebuilt.settle().await.unwrap();
    let mut again = listed(&rebuilt).await;
    let mut before = rows;
    again.sort_by(|x, y| x.0.cmp(&y.0));
    before.sort_by(|x, y| x.0.cmp(&y.0));
    assert_eq!(again, before);
}

pub async fn a_fill_sets_only_the_fields_a_row_lacks<B: Backend>(b: &B) {
    let firsts = |version| OrderList {
        version,
        with_firsts: true,
        ..OrderList::default()
    };
    let w = World::with_orders(b, firsts(1));
    let e = w.engine("a");
    let (o1, o2) = (place(&e, 500).await, place(&e, 700).await);
    pay(&e, o1).await;
    e.settle().await.unwrap();
    // o2: a fill creates an absent row. o1: a fill keeps every field
    // present, null too, and adds the ones lacking.
    let mut expected = vec![
        (
            o1.to_string(),
            json!({ "first": "placed", "total": 500, "note": null, "paid": true }),
        ),
        (o2.to_string(), json!({ "first": "placed", "total": 700 })),
    ];
    expected.sort_by(|x, y| x.0.cmp(&y.0));
    let mut built = e.rows("orders", "firsts").await.unwrap();
    built.sort_by(|x, y| x.0.cmp(&y.0));
    assert_eq!(built, expected);

    let rebuilt = w.engine_with(w.shop(firsts(2)), "b");
    let unbuilt = rebuilt.rows("orders", "firsts").await.unwrap();
    assert!(unbuilt.is_empty(), "a new version replays the log");
    rebuilt.settle().await.unwrap();
    let mut again = rebuilt.rows("orders", "firsts").await.unwrap();
    again.sort_by(|x, y| x.0.cmp(&y.0));
    assert_eq!(again, expected, "replayed, the fills give the same rows");
}

pub async fn one_tick_catches_a_projection_up_batch_by_batch<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine_with_options(
        Options {
            batch: 1,
            ..Options::default()
        },
        "a",
    );
    for total in [1, 2, 3] {
        place(&e, total).await;
    }
    e.tick().await.unwrap();
    assert_eq!(
        listed(&e).await.len(),
        3,
        "a catch-up reads on past its first batch"
    );
}

pub async fn a_projection_skips_an_event_it_fails_on<B: Backend>(b: &B) {
    let w = World::with_orders(b, OrderList::failing_on(13));
    let e = w.engine("a");
    let bad = place(&e, 13).await;
    let good = place(&e, 14).await;
    e.settle().await.unwrap();
    assert_eq!(listed(&e).await.len(), 1);
    assert!(listing(&e, good).await.is_some());
    let dead = e.dead_letters("orders").await.unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].event, e.history(&order(bad)).await.unwrap()[0].id);
}

pub async fn two_projectors_apply_each_event_once<B: Backend>(b: &B) {
    let w = World::with_orders(b, OrderList::failing_on(13));
    let (a, flaky) = w.flaky("a");
    place(&a, 13).await;
    place(&a, 14).await;
    let other = w.engine("b");
    flaky.race_on_batch(
        "orders",
        Box::pin(async move {
            other.settle().await.unwrap();
        }),
    );
    a.settle().await.unwrap();
    assert_eq!(listed(&a).await.len(), 1);
    assert_eq!(
        a.dead_letters("orders").await.unwrap().len(),
        1,
        "the batch read before b caught up applies nothing"
    );
}

pub async fn a_projection_that_stops_holds_until_rebuilt<B: Backend>(b: &B) {
    let stops = OrderList {
        fails_on: Some(13),
        on_failure: factum::OnFailure::Stop,
        ..OrderList::default()
    };
    let w = World::with_orders(b, stops);
    let e = w.engine("a");
    let first = place(&e, 1).await;
    place(&e, 13).await;
    place(&e, 14).await;
    e.settle().await.unwrap();
    let rows = listed(&e).await;
    assert_eq!(
        rows.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
        [first.to_string()],
        "nothing after the dead letter"
    );
    assert_eq!(e.dead_letters("orders").await.unwrap().len(), 1);

    let fixed = w.engine_with(w.shop(OrderList::at_version(2)), "b");
    fixed.settle().await.unwrap();
    assert_eq!(listed(&fixed).await.len(), 3);
    assert!(fixed.dead_letters("orders").await.unwrap().is_empty());
}

pub async fn a_read_never_serves_rows_another_version_built<B: Backend>(b: &B) {
    let w = World::with_orders(b, OrderList::failing_on(13));
    let e = w.engine("a");
    let o = place(&e, 500).await;
    place(&e, 13).await;
    e.settle().await.unwrap();
    assert_eq!(listed(&e).await.len(), 1);
    let dead = e.dead_letters("orders").await.unwrap()[0].event;

    // A deploy: the new version runs beside the old one on the same store.
    let v2 = w.engine_with(
        w.shop(OrderList {
            version: 2,
            ..OrderList::failing_on(13)
        }),
        "b",
    );
    assert!(listed(&v2).await.is_empty());
    assert_eq!(listing(&v2, o).await, None);
    assert!(
        v2.query("orders", &Query::table("orders"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        listed(&e).await.len(),
        1,
        "a read writes nothing: the old version's rows stand until a rebuild"
    );
    assert!(
        v2.tick().await.unwrap().done > 0,
        "the new version rebuilds"
    );
    assert_eq!(refused(e.tick().await), codes::NEWER_VERSION);
    assert_eq!(refused(e.settle().await), codes::NEWER_VERSION);
    assert_eq!(
        refused(e.rows("orders", "orders").await),
        codes::NEWER_VERSION,
        "rows a newer version built are refused, not read as none"
    );
    assert_eq!(
        refused(e.row("orders", "orders", &o.to_string()).await),
        codes::NEWER_VERSION
    );
    assert_eq!(
        refused(e.query("orders", &Query::table("orders")).await),
        codes::NEWER_VERSION
    );
    assert_eq!(
        refused(e.dead_letters("orders").await),
        codes::NEWER_VERSION
    );
    assert_eq!(
        refused(e.retry_dead_letter("orders", dead).await),
        codes::NEWER_VERSION
    );
    assert_eq!(listed(&v2).await.len(), 1);
    assert_eq!(v2.dead_letters("orders").await.unwrap().len(), 1);
    assert_eq!(
        v2.tick().await.unwrap().done,
        0,
        "the old version wrote nothing: one rebuild caught the new one up"
    );
}

/// Another program rebuilds the projection after a read, or a retry, judged
/// it current and before it reads or writes a row: a newer version, or the
/// same version with other tables.
pub async fn a_projection_rebuilt_under_a_read_is_not_served<B: Backend>(b: &B) {
    for newer in [true, false] {
        let rebuilt = || OrderList {
            version: if newer { 2 } else { 1 },
            with_customer: !newer,
            ..OrderList::failing_on(13)
        };
        let world = || async {
            let w = World::with_orders(b, OrderList::failing_on(13));
            let (e, flaky) = w.flaky("a");
            let o = place(&e, 500).await;
            place(&e, 13).await;
            e.settle().await.unwrap();
            let other = w.engine_with(w.shop(rebuilt()), "b");
            let rebuild: factum::BoxFuture<()> = Box::pin(async move {
                other.settle().await.unwrap();
            });
            (w, e, flaky, o, rebuild)
        };
        // What each read answers of a projection other code built.
        fn unbuilt<T: std::fmt::Debug>(newer: bool, read: Result<T, Error>) -> Option<T> {
            if newer {
                assert_eq!(refused(read), codes::NEWER_VERSION);
                return None;
            }
            Some(read.unwrap())
        }
        let (_w, e, flaky, _, rebuild) = world().await;
        flaky.race_on_read(rebuild);
        let rows = unbuilt(newer, e.rows("orders", "orders").await);
        assert_eq!(rows.unwrap_or_default(), []);

        let (_w, e, flaky, o, rebuild) = world().await;
        flaky.race_on_read(rebuild);
        let row = unbuilt(newer, e.row("orders", "orders", &o.to_string()).await);
        assert_eq!(row.flatten(), None);

        let (_w, e, flaky, _, rebuild) = world().await;
        flaky.race_on_read(rebuild);
        let rows = unbuilt(newer, e.query("orders", &Query::table("orders")).await);
        assert_eq!(rows.unwrap_or_default(), []);

        let (_w, e, flaky, _, rebuild) = world().await;
        flaky.race_on_read(rebuild);
        let dead = unbuilt(newer, e.dead_letters("orders").await);
        assert_eq!(dead.unwrap_or_default(), []);

        // A retry by code that would project it, raced before it reads the
        // dead letter and before it writes its batch.
        for reading in [true, false] {
            let (w, e, _, _, rebuild) = world().await;
            let dead = e.dead_letters("orders").await.unwrap()[0].event;
            let (fixed, flaky) = w.flaky_with(w.shop(OrderList::default()), "fixed");
            if reading {
                flaky.race_on_read(rebuild);
            } else {
                flaky.race_on_batch("orders", rebuild);
            }
            let retried = refused(fixed.retry_dead_letter("orders", dead).await);
            let refusal = if newer {
                codes::NEWER_VERSION
            } else {
                codes::UNKNOWN
            };
            assert_eq!(retried, refusal);
            let other = w.engine_with(w.shop(rebuilt()), "c");
            assert_eq!(listed(&other).await.len(), 1, "nothing written to its rows");
            assert_eq!(other.dead_letters("orders").await.unwrap().len(), 1);
        }
    }
}

pub async fn a_rolled_back_version_rebuilds_a_projection_on_purpose<B: Backend>(b: &B) {
    let w = World::new(b);
    let new = w.engine_with(w.shop(OrderList::at_version(2)), "new");
    place(&new, 500).await;
    place(&new, 700).await;
    new.settle().await.unwrap();

    let old = w.engine("old");
    assert_eq!(refused(old.settle().await), codes::NEWER_VERSION);
    assert_eq!(refused(old.rebuild("nothing").await), codes::UNKNOWN);
    old.rebuild("orders").await.unwrap();
    assert!(
        listed(&old).await.is_empty(),
        "rebuilt from the start, not yet caught up"
    );
    old.settle().await.unwrap();
    assert_eq!(listed(&old).await.len(), 2);
    assert!(
        listed(&new).await.is_empty(),
        "to the new version, the old one's rows are not yet built"
    );
}

// ---- reading old events and snapshots ----

pub async fn old_events_are_read_in_their_current_shape<B: Backend>(b: &B) {
    let w = World::new(b);
    let old = w.engine_with(
        factum::Model::new().command::<crate::domain::old::OldPlace>(),
        "old",
    );
    let o = id();
    let recorded = old
        .submit(sub("order.place", json!({ "order": o, "total": 9 })))
        .await
        .unwrap();
    assert_eq!(
        (
            recorded.events[0].type_version,
            recorded.events[0].data.clone()
        ),
        (1, json!({ "total": 9 }))
    );

    let e = w.engine("new");
    assert_eq!(e.state(&order(o)).await.unwrap()["currency"], "JPY");
    let history = e.history(&order(o)).await.unwrap();
    assert_eq!(
        (history[0].type_version, history[0].data["currency"].clone()),
        (2, json!("JPY"))
    );
    e.settle().await.unwrap();
    assert_eq!(listing(&e, o).await.unwrap()["currency"], "JPY");
}

/// Every kind of write the engine makes leaves the events already in the log
/// as they were committed, and so does a writer that tries to change one.
pub async fn no_write_changes_an_event_in_the_log<B: Backend>(b: &B) {
    let fails = OrderList {
        fails_on: Some(13),
        ..OrderList::default()
    };
    let w = World::with_orders(b, fails);
    // An event in an older shape, upcast by everything that reads it below.
    let old = w.engine_with(
        factum::Model::new().command::<crate::domain::old::OldPlace>(),
        "old",
    );
    let o = place(&old, 13).await;
    let log = async || {
        let store = b.reopen(&w.store);
        store.read_log(Position::default(), 1_000).await.unwrap()
    };
    let first = log().await;

    // Work put, claimed, renewed and done; snapshots; rows; a dead letter.
    let every = Options {
        snapshot_every: 1,
        ..Options::default()
    };
    let e = w.engine_with_options(every, "a");
    pay(&e, o).await;
    e.settle().await.unwrap();
    let task = e.claim_task("pack", "w1", 10_000).await.unwrap().unwrap();
    e.heartbeat(&task, 10_000).await.unwrap();
    e.finish_task(&task, Ok(json!({ "box": 1 })), "w1")
        .await
        .unwrap();
    e.settle().await.unwrap();
    assert!(e.store().snapshot(&order(o)).await.unwrap().is_some());
    let written = log().await;
    assert_eq!(written[..first.len()], first);

    // The dead letter retried, the projection rebuilt, an event rewritten.
    let fixed = w.engine_with(w.shop(OrderList::default()), "fixed");
    let dead = fixed.dead_letters("orders").await.unwrap()[0].event;
    assert!(fixed.retry_dead_letter("orders", dead).await.unwrap());
    fixed.rebuild("orders").await.unwrap();
    fixed.settle().await.unwrap();
    let mut edited = first[0].clone();
    edited.data = json!({ "total": 1 });
    let edit = Unit {
        appends: vec![Append {
            stream: order(o),
            expected: Version(0),
            events: vec![edited],
        }],
        ..Unit::default()
    };
    assert_eq!(
        e.store().commit(edit).await,
        Err(StoreError::Conflict(order(o)))
    );
    assert_eq!(log().await, written);
    let stream = e.store().read_stream(&order(o), Version(0)).await.unwrap();
    let of_order = written.into_iter().filter(|ev| ev.stream == order(o));
    assert_eq!(stream, of_order.collect::<Vec<_>>());
}

pub async fn snapshots_change_no_answer<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine_with_options(
        Options {
            snapshot_every: 10,
            ..Options::default()
        },
        "a",
    );
    let c = id();
    let stream = StreamId::new("counter", c);
    for n in 1..=250 {
        e.submit(sub("counter.add", json!({ "counter": c, "n": n })))
            .await
            .unwrap();
    }
    let total = 250 * 251 / 2;
    assert_eq!(e.state(&stream).await.unwrap()["total"], total);
    let kept = e
        .store()
        .snapshot(&stream)
        .await
        .unwrap()
        .expect("a snapshot was kept");
    assert!(kept.version.0 > 200, "kept at {:?}", kept.version);

    let rebuilt = w.engine_with(
        factum::Model::new().command::<crate::domain::AddTo<crate::domain::CountersRebuilt>>(),
        "rebuilt",
    );
    assert_eq!(
        rebuilt.state(&stream).await.unwrap()["total"],
        2 * total,
        "other code folds from the first event, not from the snapshot"
    );
    e.submit(sub("counter.add", json!({ "counter": c, "n": 1 })))
        .await
        .unwrap();
    assert_eq!(
        rebuilt.state(&stream).await.unwrap()["total"],
        2 * (total + 1)
    );
    assert_eq!(e.state(&stream).await.unwrap()["total"], total + 1);
}

// ---- queries ----

pub async fn queries_filter_and_order_by_declared_columns<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let o1 = place(&e, 500).await;
    let o2 = place(&e, 700).await;
    let o3 = place(&e, 300).await;
    let o4 = place(&e, 900).await;
    pay(&e, o2).await;
    e.settle().await.unwrap();
    let keys = |rows: Vec<(String, Value)>| rows.into_iter().map(|r| r.0).collect::<Vec<_>>();
    let s = |o: Uuid| o.to_string();

    let placed = Query::table("orders")
        .filter("status", Op::Eq, "placed")
        .order_by("total", true);
    assert_eq!(
        keys(e.query("orders", &placed).await.unwrap()),
        [s(o4), s(o1), s(o3)]
    );
    assert_eq!(
        keys(e.query("orders", &placed.clone().limit(2)).await.unwrap()),
        [s(o4), s(o1)]
    );
    let big = Query::table("orders")
        .filter("total", Op::Ge, 500)
        .order_by("total", false);
    assert_eq!(
        keys(e.query("orders", &big).await.unwrap()),
        [s(o1), s(o2), s(o4)]
    );
    let between = Query::table("orders")
        .filter("total", Op::Gt, 300)
        .filter("total", Op::Lt, 900);
    assert_eq!(keys(e.query("orders", &between).await.unwrap()).len(), 2);
    // Numbers sort before text, null before both, as in SQLite.
    let below_text = Query::table("orders").filter("total", Op::Lt, "a");
    assert_eq!(e.query("orders", &below_text).await.unwrap().len(), 4);
    let null = Query::table("orders").filter("total", Op::Ne, Value::Null);
    assert!(
        e.query("orders", &null).await.unwrap().is_empty(),
        "a comparison with null never holds"
    );

    let undeclared = Query::table("orders").filter("customer", Op::Eq, "ann");
    assert_eq!(
        refused(e.query("orders", &undeclared).await),
        "invalid_query"
    );
    assert_eq!(
        refused(e.query("orders", &Query::table("strays")).await),
        "invalid_query"
    );
}

pub async fn a_change_to_a_projections_tables_rebuilds_it<B: Backend>(b: &B) {
    let w = World::with_orders(b, OrderList::failing_on(13));
    let e = w.engine("a");
    let bad = place(&e, 13).await;
    e.settle().await.unwrap();
    assert!(listing(&e, bad).await.is_none());

    let wider = w.engine_with(
        w.shop(OrderList {
            with_customer: true,
            ..OrderList::default()
        }),
        "b",
    );
    wider.settle().await.unwrap();
    assert!(
        listing(&wider, bad).await.is_some(),
        "same version, other tables: rebuilt"
    );
    assert!(wider.dead_letters("orders").await.unwrap().is_empty());
}

pub async fn a_projections_tables_keep_their_rows_apart<B: Backend>(b: &B) {
    let w = World::with_orders(
        b,
        OrderList {
            with_paid: true,
            ..OrderList::default()
        },
    );
    let e = w.engine("a");
    let (o1, o2) = (place(&e, 500).await, place(&e, 700).await);
    pay(&e, o1).await;
    e.settle().await.unwrap();
    assert_eq!(listed(&e).await.len(), 2);
    assert_eq!(
        e.rows("orders", "paid").await.unwrap(),
        vec![(o1.to_string(), json!({}))]
    );
    assert_eq!(
        listing(&e, o1).await,
        Some(json!({ "status": "paid", "total": 500, "currency": "JPY" })),
        "the same key in another table is another row"
    );
    assert!(
        e.row("orders", "paid", &o2.to_string())
            .await
            .unwrap()
            .is_none()
    );
}

pub async fn a_projection_that_writes_an_undeclared_table_fails_the_event<B: Backend>(b: &B) {
    let w = World::with_orders(
        b,
        OrderList {
            strays_on: Some(7),
            ..OrderList::default()
        },
    );
    let e = w.engine("a");
    place(&e, 7).await;
    place(&e, 8).await;
    e.settle().await.unwrap();
    let dead = e.dead_letters("orders").await.unwrap();
    assert_eq!(dead.len(), 1);
    assert!(
        dead[0].error.contains("does not declare"),
        "{}",
        dead[0].error
    );
    assert_eq!(listed(&e).await.len(), 1);
    assert_eq!(refused(e.rows("orders", "strays").await), "invalid_query");
}

pub async fn every_store_refuses_rows_of_an_undeclared_table<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    place(&e, 5).await;
    e.settle().await.unwrap();
    let at = e.store().checkpoint("orders").await.unwrap().unwrap();
    let put = |table: &str| factum::RowOp::Put {
        table: table.into(),
        key: "k".into(),
        row: json!({ "total": 1 }),
    };
    let batch = Batch {
        projection: "orders".into(),
        from: at.clone(),
        to: at.position,
        ops: vec![put("orders"), put("strays")],
        dead: Vec::new(),
        resolved: Vec::new(),
        stop: false,
    };
    assert_eq!(
        e.store().apply_projection(batch).await,
        Err(StoreError::Undeclared {
            projection: "orders".into(),
            table: "strays".into()
        })
    );
    assert_eq!(
        e.row("orders", "orders", "k").await.unwrap(),
        None,
        "all or none"
    );
    assert_eq!(
        e.store().rows("orders", &at, "strays").await.unwrap(),
        Vec::new()
    );
}

/// A table's rows are its own, and dropping a projection's rows drops no
/// other's, though one name is the start of another (`t` and `t2`, `p` and
/// `p2`).
pub async fn rows_stay_apart_under_names_that_prefix_each_other<B: Backend>(b: &B) {
    let w = World::new(b);
    let store = &w.store;
    let names = ["p", "p2"];
    let tables = ["t", "t2"];
    let declared: Vec<factum::Table> = tables.iter().map(|t| factum::Table::new(t, &[])).collect();
    let put = |p: &str, t: &str, k: &str| factum::RowOp::Put {
        table: t.into(),
        key: k.into(),
        row: json!({ "at": format!("{p}/{t}/{k}") }),
    };
    let built = |version| Checkpoint {
        version,
        schema: String::new(),
        position: Default::default(),
        stopped: false,
    };
    let fill = |p: &'static str| Batch {
        projection: p.into(),
        from: built(1),
        to: Default::default(),
        ops: (tables.iter())
            .flat_map(|t| ["b", "a", "a2"].map(|k| put(p, t, k)))
            .collect(),
        dead: Vec::new(),
        resolved: Vec::new(),
        stop: false,
    };
    for p in names {
        store.reset_projection(p, 1, "", &declared).await.unwrap();
        store.apply_projection(fill(p)).await.unwrap();
    }
    let want = |p: &str, t: &str| -> Vec<(String, Value)> {
        ["a", "a2", "b"]
            .map(|k| (k.to_string(), json!({ "at": format!("{p}/{t}/{k}") })))
            .to_vec()
    };
    for p in names {
        for t in tables {
            assert_eq!(
                store.rows(p, &built(1), t).await.unwrap(),
                want(p, t),
                "{p}/{t}"
            );
            let all = Query::table(t);
            assert_eq!(
                store.query(p, &built(1), &all).await.unwrap(),
                want(p, t),
                "{p}/{t}"
            );
        }
    }

    store.reset_projection("p", 2, "", &declared).await.unwrap();
    let again = b.reopen(store);
    for s in [store, &again] {
        for t in tables {
            assert_eq!(
                s.rows("p", &built(2), t).await.unwrap(),
                Vec::new(),
                "p/{t} dropped"
            );
            assert_eq!(
                s.rows("p2", &built(1), t).await.unwrap(),
                want("p2", t),
                "p2/{t} kept"
            );
        }
    }
}

/// Each refusal's message names what was refused, for whoever calls the
/// store and prints its error.
pub async fn every_store_says_what_it_refused<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    let placed = sub("order.place", json!({ "order": id(), "total": 5 }));
    let key = placed.key;
    e.submit(placed).await.unwrap();
    e.settle().await.unwrap();
    fn said<T: std::fmt::Debug>(r: factum_store::Result<T>) -> String {
        r.expect_err("refused").to_string()
    }
    let again = Unit {
        key: Some(key),
        ..Unit::default()
    };
    assert_eq!(
        said(e.store().commit(again).await),
        format!("key {key} already answered")
    );
    let guarded = Unit {
        guards: vec![(WorkKind::Action, id(), id())],
        ..Unit::default()
    };
    assert_eq!(said(e.store().commit(guarded).await), "lease lost");
    let at = e.store().checkpoint("orders").await.unwrap().unwrap();
    let batch = |table: &str, resolved: Vec<Uuid>| Batch {
        projection: "orders".into(),
        from: at.clone(),
        to: at.position,
        ops: vec![factum::RowOp::Delete {
            table: table.into(),
            key: "k".into(),
        }],
        dead: Vec::new(),
        resolved,
        stop: false,
    };
    assert_eq!(
        said(
            e.store()
                .apply_projection(batch("orders", vec![id()]))
                .await
        ),
        "orders moved since the batch began"
    );
    assert_eq!(
        said(
            e.store()
                .apply_projection(batch("strays", Vec::new()))
                .await
        ),
        "orders has no table strays"
    );
}

// ---- dead letters retried ----

pub async fn a_dead_letter_retried_with_fixed_code_is_projected<B: Backend>(b: &B) {
    let w = World::with_orders(b, OrderList::failing_on(13));
    let e = w.engine("a");
    let bad = place(&e, 13).await;
    place(&e, 14).await;
    e.settle().await.unwrap();
    let dead = e.dead_letters("orders").await.unwrap()[0].event;
    assert!(
        !e.retry_dead_letter("orders", dead).await.unwrap(),
        "the same code fails again"
    );
    assert_eq!(e.dead_letters("orders").await.unwrap().len(), 1);

    let fixed = w.engine_with(w.shop(OrderList::default()), "fixed");
    assert!(fixed.retry_dead_letter("orders", dead).await.unwrap());
    assert!(fixed.dead_letters("orders").await.unwrap().is_empty());
    assert_eq!(listing(&fixed, bad).await.unwrap()["total"], 13);
    assert_eq!(
        refused(fixed.retry_dead_letter("orders", dead).await),
        "unknown"
    );
    fixed.settle().await.unwrap();
    assert_eq!(
        listed(&fixed).await.len(),
        2,
        "not rebuilt: same version, same tables"
    );
}

pub async fn a_stopped_projection_goes_on_once_its_dead_letter_is_retried<B: Backend>(b: &B) {
    let stops = |fails_on| OrderList {
        fails_on,
        on_failure: factum::OnFailure::Stop,
        ..OrderList::default()
    };
    let w = World::with_orders(b, stops(Some(13)));
    let e = w.engine("a");
    place(&e, 1).await;
    place(&e, 13).await;
    place(&e, 14).await;
    e.settle().await.unwrap();
    assert_eq!(listed(&e).await.len(), 1);

    let fixed = w.engine_with(w.shop(stops(None)), "fixed");
    let dead = fixed.dead_letters("orders").await.unwrap()[0].event;
    assert!(fixed.retry_dead_letter("orders", dead).await.unwrap());
    fixed.settle().await.unwrap();
    assert_eq!(listed(&fixed).await.len(), 3);
    place(&fixed, 15).await;
    fixed.settle().await.unwrap();
    assert_eq!(listed(&fixed).await.len(), 4);
}

pub async fn a_dead_letter_another_version_left_is_not_retried<B: Backend>(b: &B) {
    let w = World::with_orders(b, OrderList::failing_on(13));
    let e = w.engine("a");
    let bad = place(&e, 13).await;
    e.settle().await.unwrap();
    let dead = e.dead_letters("orders").await.unwrap()[0].event;

    let v2 = w.engine_with(w.shop(OrderList::at_version(2)), "b");
    assert!(v2.dead_letters("orders").await.unwrap().is_empty());
    assert_eq!(
        refused(v2.retry_dead_letter("orders", dead).await),
        "unknown"
    );
    assert_eq!(
        e.dead_letters("orders").await.unwrap().len(),
        1,
        "nothing written to the old version"
    );
    assert_eq!(listing(&e, bad).await, None);
    v2.settle().await.unwrap();
    assert!(
        listing(&v2, bad).await.is_some(),
        "the rebuild projects it with the code running now"
    );
}

pub async fn a_dead_letter_retry_that_loses_a_race_tries_again<B: Backend>(b: &B) {
    let w = World::with_orders(b, OrderList::failing_on(13));
    let e = w.engine("a");
    let bad = place(&e, 13).await;
    e.settle().await.unwrap();
    place(&e, 14).await;
    let dead = e.dead_letters("orders").await.unwrap()[0].event;

    let (fixed, store) = w.flaky_with(w.shop(OrderList::default()), "fixed");
    let other = w.engine("b");
    store.race_on_batch(
        "orders",
        Box::pin(async move {
            other.settle().await.unwrap();
        }),
    );
    assert!(
        fixed.retry_dead_letter("orders", dead).await.unwrap(),
        "the batch read before b caught up is stale: retried, not given up"
    );
    assert!(fixed.dead_letters("orders").await.unwrap().is_empty());
    assert_eq!(listed(&fixed).await.len(), 2);
    assert!(listing(&fixed, bad).await.is_some());
}

pub async fn a_dead_letter_whose_event_is_lost_is_a_fault<B: Backend>(b: &B) {
    let w = World::with_orders(b, OrderList::failing_on(13));
    let e = w.engine("a");
    let bad = place(&e, 13).await;
    e.settle().await.unwrap();
    let dead = e.dead_letters("orders").await.unwrap()[0].event;

    let (fixed, store) = w.flaky_with(w.shop(OrderList::default()), "fixed");
    store.lose_events();
    match fixed.retry_dead_letter("orders", dead).await {
        Err(Error::Fault(why)) => {
            assert!(why.contains(&bad.to_string()), "names the stream: {why}");
            assert!(why.contains("Version(1)"), "names the version: {why}");
        }
        other => panic!("expected a fault, got {other:?}"),
    }
    assert_eq!(
        fixed.dead_letters("orders").await.unwrap().len(),
        1,
        "the dead letter stays"
    );
}

// ---- process samples ----

pub async fn a_sample_holds_a_new_next_to_old_progress<B: Backend>(b: &B) {
    let w = World::new(b);
    let e = w.engine("a");
    w.payments.busy.store(1, Ordering::SeqCst);
    let (_, p) = checkout(&e, 100).await;
    e.settle().await.unwrap();
    let sample = e
        .sample(p, "charging, the first call answered busy")
        .await
        .unwrap();
    let kept: factum::Sample =
        serde_json::from_str(&serde_json::to_string(&sample).unwrap()).unwrap();
    assert_eq!(kept, sample);

    assert!(
        w.shop(OrderList::default())
            .check_samples(std::slice::from_ref(&kept))
            .is_empty()
    );
    let renamed = factum::Model::new().process::<crate::domain::CheckoutRenamed>();
    let mismatches = renamed.check_samples(std::slice::from_ref(&kept));
    assert_eq!(mismatches.len(), 1);
    assert!(
        matches!(&mismatches[0].now, Some(factum::Next::Step { key, .. }) if key == "charge-card")
    );
    let gone = factum::Model::new().check_samples(&[kept]);
    assert_eq!(gone[0].now, None);
}

// ---- runners in parallel ----

pub async fn runners_in_parallel_do_each_thing_once<B: Backend>(b: &B) {
    let w = World::new(b);
    let first = w.engine("starter");
    let mut runs = Vec::new();
    for _ in 0..20 {
        runs.push(checkout(&first, 100).await);
    }
    let mut handles = Vec::new();
    for n in 0..4 {
        let e = std::sync::Arc::new(w.engine(&format!("r{n}")));
        handles.push(tokio::spawn(async move {
            // Until a tick finds nothing: every runner races for the same work.
            for _ in 0..50 {
                if e.tick().await.unwrap().done == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    first.settle().await.unwrap();
    for (o, p) in runs {
        assert!(completed(&first, p).await, "{p}");
        assert_eq!(count(&first, o, "OrderPaid").await, 1);
    }
    assert_eq!((w.payments.calls(), w.payments.charges()), (20, 20));
}

pub async fn writers_in_parallel_keep_versions_unique<B: Backend>(b: &B) {
    let w = World::new(b);
    let c = id();
    let mut handles = Vec::new();
    for n in 0..4 {
        let e = w.engine(&format!("w{n}"));
        handles.push(tokio::spawn(async move {
            for _ in 0..25 {
                e.submit(sub("counter.add", json!({ "counter": c, "n": 1 })))
                    .await
                    .unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let e = w.engine("reader");
    let history = e.history(&StreamId::new("counter", c)).await.unwrap();
    assert_eq!(
        history.iter().map(|ev| ev.version.0).collect::<Vec<_>>(),
        (1..=100).collect::<Vec<_>>()
    );
    assert_eq!(
        e.state(&StreamId::new("counter", c)).await.unwrap()["total"],
        100
    );
}
