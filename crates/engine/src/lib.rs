//! factum's engine: the effect half. It reads the clock, talks to the
//! store, calls actions and hands tasks to workers; every decision it acts
//! on is made by `factum-core`'s pure functions.
//!
//! A program declares a [`Model`], opens an [`Engine`] on a store, submits
//! commands, and calls [`Engine::tick`] (or [`Engine::settle`]) to move the
//! work that outlives a command: processes, actions, schedules, recurring
//! commands, waits and projections.
//!
//! # Projections
//!
//! A [`Projection`] turns each event into [`RowOp`]s on the tables it
//! declares; it reads no row. Which op to answer:
//!
//! - the whole row: [`RowOp::Put`];
//! - some fields, the last event's value kept: [`RowOp::Merge`];
//! - some fields, the first event's value kept (when a thing was first
//!   asked): [`RowOp::Fill`];
//! - no row any more: [`RowOp::Delete`].
//!
//! [`Engine::tick`] writes the rows; [`Engine::query`], [`Engine::rows`] and
//! [`Engine::row`] read them, as of the last tick.
//!
//! # Two versions of a program on one store
//!
//! A projection's checkpoint keeps the [`Projection::version`] and tables
//! that built it; [`Store::checkpoint`] answers it. Against the program
//! running now:
//!
//! | built by | a tick | a read |
//! |---|---|---|
//! | the same version and tables | catches it up | answers its rows |
//! | a lower version, or the same with other tables | rebuilds it from the whole log | answers no rows |
//! | a higher version | is refused [`codes::NEWER_VERSION`], its other work done | is refused the same |
//!
//! The refusal is an [`Error::Rejected`] with that code. A program that gets
//! it hands over to the newer one and does not retry; one rolled back on
//! purpose calls [`Engine::rebuild`], then ticks.
//!
//! To test either, open two engines on one store, their models declaring the
//! projection at two versions, and settle the higher first. A store's own
//! tables are no interface: they change between versions of factum.

mod clock;
mod engine;
mod model;
mod projector;
mod reads;
mod work;

pub use clock::{Clock, ManualClock, SystemClock};
pub use engine::{Applied, DISPATCH, Engine, Error, Fault, Options, ProcessView, Submission, Tick};
pub use model::{ActionAnswer, BoxFuture, Model};
pub use reads::Mismatch;
pub use work::ClaimedTask;

pub use factum_core::{
    ActionPolicy, Aggregate, By, Command, Decision, Event, Finished, Instant, NewEvent, Next,
    OnFailure, Op, Outcome, Process, Progress, Projection, Query, Recorded, Recurring, Rejection,
    RetryPolicy, RowOp, Sample, StartsOn, Step, StreamId, Table, TaskType, Upcast, Uuid, Value,
    Version, codes,
};
pub use factum_store::{DeadLetter, MemoryStore, Store, StoreError};
