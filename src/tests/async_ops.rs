//! The bookkeeping behind many operations in flight per connection —
//! the work request table and the staging allocator — and the checks
//! the `submit_*` operations make before anything reaches a device.

use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;

use crate::clients::{GroupConnection, RegisteredBuffer, Slot, StagingAlloc};
use crate::rdma::wr_table::{Taken, WrTable};
use crate::rdma::{CompletionError, CompletionStatus};
use crate::*;

fn failure(status: CompletionStatus) -> CompletionError {
    CompletionError {
        status,
        op: String::new(),
        detail: "test".into(),
    }
}

/// Post `n` requests named `op`, returning their ids.
fn post(table: &mut WrTable, n: usize, op: &'static str) -> Vec<u64> {
    (0..n)
        .map(|_| {
            let id = table.next_id();
            table.posted(id, op);
            id
        })
        .collect()
}

#[test]
fn wr_ids_are_never_reused() {
    let mut table = WrTable::default();
    let ids = post(&mut table, 3, "read");
    assert_eq!(ids, vec![0, 1, 2]);
    table.completed(1, Ok(()));
    assert!(matches!(table.take(1), Taken::Done(Ok(()))));
    // A taken id is gone; the next one is fresh.
    assert!(matches!(table.take(1), Taken::Unknown));
    assert_eq!(table.next_id(), 3);
}

#[test]
fn completions_in_any_order_reach_their_own_request() {
    let mut table = WrTable::default();
    let ids = post(&mut table, 3, "read");
    assert_eq!(table.in_flight(), 3);

    // The last request completes first, with a failure; the others
    // are still in flight. Nothing is lost by draining out of order.
    table.completed(ids[2], Err(failure(CompletionStatus::RemoteAccess)));
    assert_eq!(table.in_flight(), 2);
    assert!(matches!(table.take(ids[0]), Taken::Pending));
    assert!(matches!(table.take(ids[1]), Taken::Pending));

    table.completed(ids[0], Ok(()));
    table.completed(ids[1], Err(failure(CompletionStatus::Flushed)));
    assert_eq!(table.in_flight(), 0);

    assert!(matches!(table.take(ids[1]), Taken::Done(Err(e)) if e.status == CompletionStatus::Flushed));
    assert!(matches!(table.take(ids[0]), Taken::Done(Ok(()))));
    match table.take(ids[2]) {
        // The table names the failed operation: the completion only
        // carries the id.
        Taken::Done(Err(e)) => {
            assert_eq!(e.status, CompletionStatus::RemoteAccess);
            assert_eq!(e.op, "read");
        }
        other => panic!("expected the failed read, got {other:?}"),
    }
}

#[test]
fn abandoned_requests_count_in_flight_until_their_completion() {
    let mut table = WrTable::default();
    let ids = post(&mut table, 2, "write");

    table.abandon(ids[0]);
    // Still owed a completion: the queue depth must keep counting it,
    // and the device may still touch its memory.
    assert_eq!(table.in_flight(), 2);
    assert!(table.is_outstanding(ids[0]));
    assert!(matches!(table.take(ids[0]), Taken::Unknown));

    // Its completion arrives and is dropped.
    table.completed(ids[0], Ok(()));
    assert_eq!(table.in_flight(), 1);
    assert!(!table.is_outstanding(ids[0]));
    assert!(matches!(table.take(ids[0]), Taken::Unknown));

    // Abandoning a completed request drops its outcome at once.
    table.completed(ids[1], Ok(()));
    assert!(!table.is_outstanding(ids[1]));
    table.abandon(ids[1]);
    assert!(matches!(table.take(ids[1]), Taken::Unknown));
    assert_eq!(table.in_flight(), 0);
}

#[test]
fn stray_completions_do_not_corrupt_the_table() {
    let mut table = WrTable::default();
    let ids = post(&mut table, 1, "read");
    // A completion for an id this table never posted.
    table.completed(99, Ok(()));
    assert!(matches!(table.take(ids[0]), Taken::Pending));
    // The count never underflows.
    table.completed(ids[0], Ok(()));
    table.completed(100, Ok(()));
    assert_eq!(table.in_flight(), 0);
}

#[test]
fn staging_alloc_is_first_fit_and_coalesces() {
    let mut alloc = StagingAlloc::new(100);
    assert!(alloc.is_idle());
    let a = alloc.alloc(30).unwrap();
    let b = alloc.alloc(30).unwrap();
    let c = alloc.alloc(30).unwrap();
    assert_eq!((a.start, b.start, c.start), (0, 30, 60));
    assert_eq!(alloc.largest_free(), 10);
    assert!(!alloc.is_idle());

    // Out-of-order frees: the hole in the middle is reused first fit.
    alloc.free(b);
    assert_eq!(alloc.alloc(20).unwrap(), Slot { start: 30, len: 20 });
    // 50..60 and 90..100 are free, not adjacent.
    assert_eq!(alloc.largest_free(), 10);
    assert!(alloc.alloc(11).is_none());

    // Freeing everything merges back into one span.
    alloc.free(a);
    alloc.free(c);
    alloc.free(Slot { start: 30, len: 20 });
    assert!(alloc.is_idle());
    assert_eq!(alloc.largest_free(), 100);
    assert_eq!(alloc.alloc(100).unwrap(), Slot { start: 0, len: 100 });
    assert!(alloc.alloc(1).is_none());
}

#[test]
fn staging_alloc_merges_with_both_neighbors() {
    let mut alloc = StagingAlloc::new(30);
    let a = alloc.alloc(10).unwrap();
    let b = alloc.alloc(10).unwrap();
    let c = alloc.alloc(10).unwrap();
    alloc.free(a);
    alloc.free(c);
    assert_eq!(alloc.largest_free(), 10);
    // Bridges the two free spans into one.
    alloc.free(b);
    assert!(alloc.is_idle());
    assert_eq!(alloc.largest_free(), 30);
}

/// A region of 4096 bytes at 0x1000, shared as elements of the given
/// layout, with no session behind it.
fn region(elem_size: u32, elem_align: u32, elem_type: &str) -> RemoteMemoryRegion {
    RemoteMemoryRegion {
        connection: Rc::new(RefCell::new(GroupConnection::empty())),
        remote_addr: 0x1000,
        size: 4096,
        rkey: 1,
        group: 0,
        elem_size,
        elem_align,
        elem_type: elem_type.into(),
    }
}

fn kind<T: std::fmt::Debug>(result: io::Result<T>) -> io::ErrorKind {
    result.unwrap_err().kind()
}

#[test]
fn submitted_staged_operations_check_before_connecting() {
    let bytes = region(1, 1, "u8");
    let mut buf = [0u8; 8];
    // Out of bounds, or larger than the destination: bad input.
    assert_eq!(kind(bytes.submit_read(4090, 8)), io::ErrorKind::InvalidInput);
    assert_eq!(kind(bytes.submit_read_into(4090, 8, &mut buf)), io::ErrorKind::InvalidInput);
    assert_eq!(kind(bytes.submit_read_into(0, 16, &mut buf)), io::ErrorKind::InvalidInput);
    assert_eq!(kind(bytes.submit_write(4090, &buf)), io::ErrorKind::InvalidInput);
    // Valid input: the failure is for want of the connection.
    assert_ne!(kind(bytes.submit_read(0, 8)), io::ErrorKind::InvalidInput);
    assert_ne!(kind(bytes.submit_read_into(0, 8, &mut buf)), io::ErrorKind::InvalidInput);
    assert_ne!(kind(bytes.submit_write(0, &buf)), io::ErrorKind::InvalidInput);

    let words = region(8, 8, "u64");
    let mut out = [0u64; 2];
    // Layout mismatch, bounds, and alignment, as the blocking typed
    // operations check them.
    assert_eq!(kind(words.submit_read_typed::<u32>(0, 2)), io::ErrorKind::InvalidInput);
    assert_eq!(kind(words.submit_read_typed::<u64>(511, 2)), io::ErrorKind::InvalidInput);
    assert_eq!(kind(words.submit_read_into_typed(511, &mut out)), io::ErrorKind::InvalidInput);
    assert_eq!(kind(words.submit_write_typed(511, &out)), io::ErrorKind::InvalidInput);
    assert_ne!(kind(words.submit_read_typed::<u64>(0, 2)), io::ErrorKind::InvalidInput);
    assert_ne!(kind(words.submit_read_into_typed(0, &mut out)), io::ErrorKind::InvalidInput);
    assert_ne!(kind(words.submit_write_typed(0, &out)), io::ErrorKind::InvalidInput);
}

#[test]
fn submitted_registered_operations_check_before_touching_the_device() {
    let u64_region = region(8, 8, "u64");
    let mut buffer = RegisteredBuffer {
        group: 0,
        connection: Rc::new(RefCell::new(GroupConnection::empty())),
        generation: Cell::new(0),
        mr: RefCell::new(None),
        buf: vec![0u64; 4],
    };
    // More elements than the buffer holds; beyond the region's end.
    assert_eq!(
        kind(u64_region.submit_read_into_registered(0, 5, &mut buffer)),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        kind(u64_region.submit_read_into_registered(511, 2, &mut buffer)),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        kind(u64_region.submit_write_from_registered(511, 2, &buffer)),
        io::ErrorKind::InvalidInput
    );
    // Valid input: the failure is for want of the connection.
    assert_ne!(
        kind(u64_region.submit_read_into_registered(0, 4, &mut buffer)),
        io::ErrorKind::InvalidInput
    );
    assert_ne!(
        kind(u64_region.submit_write_from_registered(0, 4, &buffer)),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn wait_all_of_nothing_is_nothing() {
    let results: Vec<io::Result<()>> = wait_all(Vec::new());
    assert!(results.is_empty());
}

fn unconnected_buffer(len: usize) -> RegisteredBuffer<u64> {
    RegisteredBuffer {
        group: 0,
        connection: Rc::new(RefCell::new(GroupConnection::empty())),
        generation: Cell::new(0),
        mr: RefCell::new(None),
        buf: vec![7u64; len],
    }
}

#[test]
fn owned_submits_hand_the_buffer_back_on_failure() {
    let u64_region = region(8, 8, "u64");
    // Bad input: refused before anything is posted, buffer returned
    // intact.
    let (e, buffer) = u64_region
        .submit_read_into_owned(0, 5, unconnected_buffer(4))
        .unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(buffer.as_slice(), &[7u64; 4]);
    let (e, buffer) = u64_region
        .submit_write_from_owned(511, 2, buffer)
        .unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
    // Valid input: the failure is for want of the connection, and the
    // buffer still comes back.
    let (e, buffer) = u64_region
        .submit_read_into_owned(0, 4, buffer)
        .unwrap_err();
    assert_ne!(e.kind(), io::ErrorKind::InvalidInput);
    let (e, buffer) = u64_region
        .submit_write_from_owned(0, 4, buffer)
        .unwrap_err();
    assert_ne!(e.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(buffer.len(), 4);
}
