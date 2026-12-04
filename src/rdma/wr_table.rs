//! The bookkeeping of a connection's outstanding work requests: which
//! are in flight, which completed (and how), and which nobody waits
//! for any more.
//!
//! Pure data, no verbs calls: [`super::verbs::Connection`] drives it —
//! `posted` after a successful post, `completed` for every completion
//! its batched `poll_cq` returns — so the rules are testable without
//! hardware. The two rules that keep a shared queue pair sound with
//! many requests in flight:
//!
//! - **a completion is never discarded**: whichever caller polls the
//!   completion queue, every entry it drains is recorded under its
//!   work request id, for its own waiter to [`WrTable::take`];
//! - **`in_flight` drops only on completions** — abandoned requests
//!   included — so the count of requests the completion queue may
//!   still have to report never exceeds what it was sized for.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

use super::verbs::CompletionError;

/// Where one work request stands.
#[derive(Debug)]
enum WrState {
    /// Posted; its completion has not been polled yet.
    Posted,
    /// Completed; the outcome waits for its waiter.
    Done(Result<(), CompletionError>),
    /// Posted, but nobody waits for it any more (its waiter timed out
    /// or went away): its completion is dropped on arrival.
    Abandoned,
}

/// What [`WrTable::take`] found for a work request.
#[derive(Debug)]
pub(crate) enum Taken {
    /// It completed: here is the outcome, now removed from the table.
    Done(Result<(), CompletionError>),
    /// Still in flight.
    Pending,
    /// No such request: never posted here, already taken, or
    /// abandoned.
    Unknown,
}

/// The hasher of the table's keys: work request ids are trusted,
/// sequential integers, so one multiply (by an odd constant, the
/// golden ratio's: a bijection that spreads consecutive ids over the
/// high bits hashbrown's control bytes use) replaces SipHash, whose
/// DoS resistance buys nothing here and costs ~15 ns per lookup — paid
/// several times per operation, on the latency path (post, every
/// completion, every poll of a waiter).
#[derive(Default)]
pub(crate) struct WrIdHasher(u64);

impl Hasher for WrIdHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write_u64(&mut self, id: u64) {
        self.0 = id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }

    /// Only `u64` keys are hashed (`write_u64`); this fallback keeps
    /// the hasher total, mixing any other bytes in the same way.
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(byte)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }
}

/// The outstanding work requests of one connection.
#[derive(Debug, Default)]
pub(crate) struct WrTable {
    /// Per work request id: the operation's name (for errors) and its
    /// state.
    entries: HashMap<u64, (&'static str, WrState), BuildHasherDefault<WrIdHasher>>,
    /// Requests posted whose completion has not been polled yet,
    /// abandoned ones included.
    in_flight: usize,
    /// The next work request id to hand out.
    next_id: u64,
}

impl WrTable {
    /// A fresh work request id. Ids are never reused within a
    /// connection, so a late completion cannot be mistaken for a
    /// newer request's.
    pub(crate) fn next_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1);
        id
    }

    /// Record that request `wr_id`, an `op`, was posted.
    pub(crate) fn posted(&mut self, wr_id: u64, op: &'static str) {
        self.entries.insert(wr_id, (op, WrState::Posted));
        self.in_flight += 1;
    }

    /// Record the completion of request `wr_id`. A failure's `op` is
    /// filled in from the table: the completion queue knows ids, not
    /// operation names.
    pub(crate) fn completed(&mut self, wr_id: u64, outcome: Result<(), CompletionError>) {
        self.in_flight = self.in_flight.saturating_sub(1);
        match self.entries.get_mut(&wr_id) {
            Some((_, WrState::Abandoned)) => {
                self.entries.remove(&wr_id);
            }
            Some((op, state @ WrState::Posted)) => {
                *state = WrState::Done(outcome.map_err(|mut e| {
                    e.op = (*op).to_owned();
                    e
                }));
            }
            // A duplicate completion, or one for a request this table
            // never saw: nothing waits for it.
            Some((_, WrState::Done(_))) | None => {}
        }
    }

    /// Take the outcome of request `wr_id` if it completed.
    pub(crate) fn take(&mut self, wr_id: u64) -> Taken {
        match self.entries.get(&wr_id) {
            Some((_, WrState::Done(_))) => match self.entries.remove(&wr_id) {
                Some((_, WrState::Done(outcome))) => Taken::Done(outcome),
                _ => unreachable!("the entry was just seen done"),
            },
            Some((_, WrState::Posted)) => Taken::Pending,
            Some((_, WrState::Abandoned)) | None => Taken::Unknown,
        }
    }

    /// Stop waiting for request `wr_id`: a completed one is dropped
    /// now, an outstanding one when its completion arrives — it stays
    /// counted in flight until then.
    pub(crate) fn abandon(&mut self, wr_id: u64) {
        match self.entries.get_mut(&wr_id) {
            Some((_, state @ WrState::Posted)) => *state = WrState::Abandoned,
            Some((_, WrState::Done(_))) => {
                self.entries.remove(&wr_id);
            }
            Some((_, WrState::Abandoned)) | None => {}
        }
    }

    /// Whether request `wr_id` is posted and its completion not yet
    /// polled — abandoned requests included: until its completion
    /// arrives, the device may still touch the request's local memory.
    pub(crate) fn is_outstanding(&self, wr_id: u64) -> bool {
        matches!(
            self.entries.get(&wr_id),
            Some((_, WrState::Posted | WrState::Abandoned))
        )
    }

    /// Requests whose completion has not been polled yet.
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight
    }
}
