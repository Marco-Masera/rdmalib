use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::io;
use std::rc::Rc;

use crate::clients::{GroupConnection, GroupTuple, RegionEntry, RegisteredBuffer};
use crate::meta::{Message, RegionDesc, TupleDesc};
use crate::*;

/// The catalog's description of a region named `name` (id `id`),
/// shared as one-byte elements.
fn desc(id: u32, name: &str) -> RegionDesc {
    RegionDesc {
        id,
        name: name.into(),
        size: 12288,
        elem_size: 1,
        elem_align: 1,
        elem_type: "u8".into(),
    }
}

/// The group's served tuple of the region `region_id`, at a fixed
/// address and size, with the given rkey.
fn tuple(region_id: u32, rkey: u32) -> TupleDesc {
    TupleDesc {
        region_id,
        remote_addr: 0x1000,
        size: 4096,
        rkey,
    }
}

/// The exchange of `group`'s session: the catalog, then the group's
/// tuples.
fn exchange(group: u32, regions: Vec<RegionDesc>, tuples: Vec<TupleDesc>) -> (Message, Message) {
    (
        Message::Metadata { regions },
        Message::Tuples { group, tuples },
    )
}

/// A region of 4096 bytes at 0x1000, shared as elements of the given
/// layout, with no session behind it: its reads fail for want of the
/// group's RDMA connection, not for bad input.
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

#[test]
fn provider_starts_empty() {
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());
    // No session has ever run: the cache is empty, so no name is
    // catalogued — and the error names what was looked up.
    assert_eq!(
        provider.find_remote_by_name("missing", 0).unwrap_err(),
        GetRegionError::NotFound(RegionNotFound {
            name: "missing".into()
        })
    );
    // Nothing connects until a join_and_fetch, and one without a
    // reachable remote fails here.
    assert!(provider.join_and_fetch(0).is_err());
}

#[test]
fn reconnect_runs_the_session_itself() {
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());

    // Not a flag-drop: reconnect establishes a fresh session, all in
    // this call — on a group no session ever joined, a first session.
    // No remote is up, so the attempt errs rather than silently
    // doing nothing.
    assert!(provider.reconnect(0).is_err());

    // The failed session left the channel dropped — still "fresh
    // next time" — so the retry is the same call.
    assert!(provider.reconnect(0).is_err());
}

#[test]
fn lookup_by_name_and_group() {
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());
    // A region named "heap" (id 7), bound for groups 0 and 3 — each
    // through its own tuple.
    provider.regions.borrow_mut().insert(
        "heap".into(),
        RegionEntry {
            id: 7,
            elem_size: 1,
            elem_align: 1,
            elem_type: "u8".into(),
            groups: HashMap::from([
                (
                    0,
                    GroupTuple {
                        remote_addr: 0x1000,
                        size: 4096,
                        rkey: 1,
                    },
                ),
                (
                    3,
                    GroupTuple {
                        remote_addr: 0x2000,
                        size: 8192,
                        rkey: 2,
                    },
                ),
            ]),
        },
    );

    // Each group resolves the name through its own binding, and the
    // region reports the group used.
    let zero = provider.find_remote_by_name("heap", 0).unwrap();
    assert_eq!(
        (zero.remote_addr, zero.size, zero.rkey, zero.group),
        (0x1000, 4096, 1, 0)
    );
    assert_eq!((zero.elem_size, zero.elem_align), (1, 1));

    let grouped = provider.find_remote_by_name("heap", 3).unwrap();
    assert_eq!(
        (
            grouped.remote_addr,
            grouped.size,
            grouped.rkey,
            grouped.group
        ),
        (0x2000, 8192, 2, 3)
    );

    // A group the region has no binding for: catalogued,
    // unavailable — a join_and_fetch of the group is needed.
    assert_eq!(
        provider.find_remote_by_name("heap", 7).unwrap_err(),
        GetRegionError::Unavailable {
            name: "heap".into(),
            group: 7
        }
    );
    // Another name: simply not catalogued.
    assert_eq!(
        provider.find_remote_by_name("stack", 0).unwrap_err(),
        GetRegionError::NotFound(RegionNotFound {
            name: "stack".into()
        })
    );
}

#[test]
fn ingest_serves_each_group_its_own_binding() {
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());

    // A first session of group 0: the catalog, and group 0's tuples.
    provider
        .ingest(0, exchange(0, vec![desc(7, "heap")], vec![tuple(7, 1)]))
        .unwrap();
    let region = provider.find_remote_by_name("heap", 0).unwrap();
    assert_eq!(
        (region.remote_addr, region.size, region.rkey, region.group),
        (0x1000, 4096, 1, 0)
    );

    // A session of group 3 over the same catalog: another binding
    // of the same region, group 0's untouched.
    provider
        .ingest(3, exchange(3, vec![desc(7, "heap")], vec![tuple(7, 2)]))
        .unwrap();
    let grouped = provider.find_remote_by_name("heap", 3).unwrap();
    assert_eq!(
        (grouped.remote_addr, grouped.rkey, grouped.group),
        (0x1000, 2, 3)
    );
    assert_eq!(provider.find_remote_by_name("heap", 0).unwrap().rkey, 1);

    // A refresh of group 0 whose exchange serves no tuple for the
    // region: the group's binding is gone, the region remaining
    // catalogued for the other group.
    provider
        .ingest(0, exchange(0, vec![desc(7, "heap")], vec![]))
        .unwrap();
    assert_eq!(
        provider.find_remote_by_name("heap", 0).unwrap_err(),
        GetRegionError::Unavailable {
            name: "heap".into(),
            group: 0
        }
    );
    assert!(provider.find_remote_by_name("heap", 3).is_ok());

    // A re-request carrying a rotated rkey (the re-granted window
    // path): the group's binding is replaced, not duplicated.
    provider
        .ingest(3, exchange(3, vec![desc(7, "heap")], vec![tuple(7, 9)]))
        .unwrap();
    assert_eq!(provider.find_remote_by_name("heap", 3).unwrap().rkey, 9);
}

#[test]
fn ingest_replaces_the_catalog_and_resets_a_re_registered_name() {
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());
    provider
        .ingest(
            0,
            exchange(
                0,
                vec![desc(7, "heap"), desc(8, "counters")],
                vec![tuple(7, 1), tuple(8, 2)],
            ),
        )
        .unwrap();
    assert!(provider.find_remote_by_name("counters", 0).is_ok());

    // The catalog is complete: a region gone from it is gone from
    // the cache.
    provider
        .ingest(0, exchange(0, vec![desc(7, "heap")], vec![tuple(7, 1)]))
        .unwrap();
    assert_eq!(
        provider.find_remote_by_name("counters", 0).unwrap_err(),
        GetRegionError::NotFound(RegionNotFound {
            name: "counters".into()
        })
    );

    // Group 3 binds the region as it stands...
    provider
        .ingest(3, exchange(3, vec![desc(7, "heap")], vec![tuple(7, 5)]))
        .unwrap();
    // ...then the remote re-registers it under the same name: a
    // fresh id (registering under a taken name replaces the
    // region), and the entry resets with it — group 3's binding of
    // the old registration dies, group 0 holds the fresh one.
    provider
        .ingest(0, exchange(0, vec![desc(9, "heap")], vec![tuple(9, 6)]))
        .unwrap();
    assert_eq!(
        provider.find_remote_by_name("heap", 3).unwrap_err(),
        GetRegionError::Unavailable {
            name: "heap".into(),
            group: 3
        }
    );
    let region = provider.find_remote_by_name("heap", 0).unwrap();
    assert_eq!(region.rkey, 6);
    // One entry per name: the fresh registration replaced the old,
    // not joined it.
    assert_eq!(provider.regions.borrow().len(), 1);
}

#[test]
fn ingest_rejects_crossed_and_unexpected_replies() {
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());

    // The reply's group must be the session's: a stale or crossed
    // exchange is an error, never ingested.
    let err = provider
        .ingest(3, exchange(0, vec![desc(7, "heap")], vec![tuple(7, 1)]))
        .unwrap_err();
    assert!(err.to_string().contains("served group 0"), "{err}");
    assert!(provider.regions.borrow().is_empty());

    // So is a reply that is not the catalog and the tuples at all.
    let err = provider
        .ingest(0, (Message::Update, Message::Update))
        .unwrap_err();
    assert!(err.to_string().contains("other than the catalog"), "{err}");
    assert!(provider.regions.borrow().is_empty());
}

#[test]
fn find_remote_by_name_resolves_and_reports() {
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());

    // No session has ever run and no region is catalogued: the name
    // is simply not there.
    assert_eq!(
        provider.find_remote_by_name("heap", 0).unwrap_err(),
        GetRegionError::NotFound(RegionNotFound {
            name: "heap".into()
        })
    );

    // A catalogued region, but no binding for the group has been
    // served (as if no join_and_fetch of the group had succeeded):
    // no binding for the group.
    provider.regions.borrow_mut().insert(
        "heap".into(),
        RegionEntry {
            id: 7,
            elem_size: 1,
            elem_align: 1,
            elem_type: "u8".into(),
            groups: HashMap::new(),
        },
    );
    assert_eq!(
        provider.find_remote_by_name("heap", 0).unwrap_err(),
        GetRegionError::Unavailable {
            name: "heap".into(),
            group: 0
        }
    );

    // With the group's binding cached — as a served session leaves
    // it — the lookup hands out the region.
    provider
        .regions
        .borrow_mut()
        .get_mut("heap")
        .unwrap()
        .groups
        .insert(
            0,
            GroupTuple {
                remote_addr: 0x1000,
                size: 4096,
                rkey: 1,
            },
        );
    let region = provider.find_remote_by_name("heap", 0).unwrap();
    assert_eq!(
        (region.remote_addr, region.rkey, region.group),
        (0x1000, 1, 0)
    );

    // The same region through a group that never joined: still
    // unavailable, with the group named in the error.
    assert_eq!(
        provider.find_remote_by_name("heap", 3).unwrap_err(),
        GetRegionError::Unavailable {
            name: "heap".into(),
            group: 3
        }
    );
}

#[test]
fn read_bounds_are_checked_before_connecting() {
    let region = region(1, 1, "u8");
    let mut buf = [0u8; 8];

    // Beyond the region's end.
    assert!(region.read_into(4090, 8, &mut buf).is_err());
    // Larger than the destination buffer.
    assert!(region.read_into(0, 16, &mut buf).is_err());
    // The allocating read checks the region bounds too. All of these
    // fail before any connection is attempted.
    assert!(region.read(4090, 8).is_err());
}

#[test]
fn typed_read_bounds_and_alignment_are_checked_before_connecting() {
    let region = region(4, 4, "u32");

    // 2 u32s at element offset 1023 (bytes 4092..4100) exceed the
    // 4096-byte region.
    assert_eq!(
        region.read_typed::<u32>(1023, 2).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    // A misaligned region base (0x1002 here) is rejected for u32
    // elements: element offsets themselves are always aligned.
    let misaligned = RemoteMemoryRegion {
        connection: Rc::new(RefCell::new(GroupConnection::empty())),
        remote_addr: 0x1002,
        size: 4096,
        rkey: 1,
        group: 0,
        elem_size: 4,
        elem_align: 4,
        elem_type: "u32".into(),
    };
    assert_eq!(
        misaligned.read_typed::<u32>(0, 1).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    // A whole-buffer typed read of 2048 u32s exceeds the region.
    let mut buf = [0u32; 2048];
    assert_eq!(
        region.read_into_typed(0, &mut buf).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    // An element offset past the region's end, even with nothing to
    // read. (An empty read at the end offset, 1024, stays in bounds —
    // like `vec[1024..1024]` — and only fails later, for want of the
    // connection.)
    assert_eq!(
        region.read_typed::<u32>(1025, 0).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );

    // In bounds and of the registered element layout — this one fails
    // later, for want of the group's connection: there is no RDMA
    // stack here and no session has run, but the error is no longer
    // an input error. Element offset 1 = bytes 4..8.
    assert_ne!(
        region.read_typed::<u32>(1, 1).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn typed_mismatch_with_the_registered_layout_is_rejected() {
    // A region shared as u64s.
    let region = region(8, 8, "u64");

    // A u32 view of it: layout mismatch, rejected before any read is
    // attempted — with both type names in the error.
    let err = region.read_typed::<u32>(0, 2).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    let msg = err.to_string();
    assert!(msg.contains("u64"), "{msg}");
    assert!(msg.contains("u32"), "{msg}");

    let mut buf = [0u32; 2];
    assert_eq!(
        region.read_into_typed(0, &mut buf).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    // The matching type still passes the layout check.
    assert_ne!(
        region.read_typed::<u64>(0, 1).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn write_bounds_are_checked_before_connecting() {
    let region = region(1, 1, "u8");

    // Beyond the region's end.
    assert_eq!(
        region.write(4090, &[0u8; 8]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    // In bounds, but no session has run: the failure is for want of
    // the group's connection, not bad input.
    assert_ne!(
        region.write(0, &[0u8; 16]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    // An empty write at the end offset stays in bounds — like
    // `vec[4096..4096]` — and fails later, for want of the connection.
    assert_ne!(
        region.write(4096, &[]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn typed_write_bounds_and_alignment_are_checked_before_connecting() {
    let region = region(4, 4, "u32");

    // 2 u32s at element offset 1023 (bytes 4092..4100) exceed the
    // 4096-byte region.
    assert_eq!(
        region
            .write_typed::<u32>(1023, &[0u32; 2])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    // A misaligned region base (0x1002 here) is rejected for u32
    // elements: element offsets themselves are always aligned.
    let misaligned = RemoteMemoryRegion {
        connection: Rc::new(RefCell::new(GroupConnection::empty())),
        remote_addr: 0x1002,
        size: 4096,
        rkey: 1,
        group: 0,
        elem_size: 4,
        elem_align: 4,
        elem_type: "u32".into(),
    };
    assert_eq!(
        misaligned
            .write_typed::<u32>(0, &[0u32; 1])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    // A whole-buffer typed write of 2048 u32s exceeds the region.
    assert_eq!(
        region
            .write_typed::<u32>(0, &[0u32; 2048])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    // An element offset past the region's end, even with nothing to
    // write. (An empty write at the end offset, 1024, stays in bounds
    // — like `vec[1024..1024]` — and fails later, for want of the
    // connection.)
    assert_eq!(
        region.write_typed::<u32>(1025, &[]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_ne!(
        region.write_typed::<u32>(1024, &[]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );

    // In bounds and of the registered element layout — this one fails
    // later, for want of the group's connection: there is no RDMA
    // stack here and no session has run, but the error is no longer
    // an input error. Element offset 1 = bytes 4..8.
    assert_ne!(
        region.write_typed::<u32>(1, &[0u32; 1]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn typed_write_mismatch_with_the_registered_layout_is_rejected() {
    // A region shared as u64s.
    let region = region(8, 8, "u64");

    // A u32 view of it: layout mismatch, rejected before any write is
    // attempted — with both type names in the error.
    let err = region.write_typed::<u32>(0, &[0u32; 2]).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    let msg = err.to_string();
    assert!(msg.contains("u64"), "{msg}");
    assert!(msg.contains("u32"), "{msg}");
    // The matching type passes the layout check and fails later, for
    // want of the connection.
    assert_ne!(
        region.write_typed::<u64>(0, &[0u64; 1]).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn staging_capacity_is_configurable() {
    // The default: 1 MiB.
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());
    assert_eq!(provider.staging_capacity(), 1 << 20);

    // The builder tunes it...
    let tuned =
        RemoteMemorySession::new(RemoteMemoryProviderAddr::default()).with_staging_capacity(4 << 20);
    assert_eq!(tuned.staging_capacity(), 4 << 20);
    // ...and degenerate values are clamped to what a pool can be:
    // non-empty, and addressable by one RDMA operation.
    assert_eq!(
        RemoteMemorySession::new(RemoteMemoryProviderAddr::default())
            .with_staging_capacity(0)
            .staging_capacity(),
        1
    );

    // A live group's connection slot follows a later change: its
    // capacity is updated and its pool dropped, to be re-created
    // lazily at the new size.
    tuned.connections.borrow_mut().insert(
        0,
        Rc::new(RefCell::new(GroupConnection::with_capacity(4096))),
    );
    tuned.set_staging_capacity(8192);
    let slot = Rc::clone(tuned.connections.borrow().get(&0).unwrap());
    let slot = slot.borrow();
    assert_eq!(slot.capacity, 8192);
    assert!(slot.staging.is_none());
}

#[test]
fn register_buffer_needs_a_session_and_a_connection() {
    let provider = RemoteMemorySession::new(RemoteMemoryProviderAddr::default());

    // No session for the group yet: a join_and_fetch is needed first.
    let err = provider.register_buffer(0, vec![0u8; 8]).unwrap_err();
    assert_ne!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(err.to_string().contains("join_and_fetch"), "{err}");

    // A connection slot with no connection in it (no rendezvous has
    // run): the same story.
    provider.connections.borrow_mut().insert(
        0,
        Rc::new(RefCell::new(GroupConnection::empty())),
    );
    let err = provider.register_buffer(0, vec![0u8; 8]).unwrap_err();
    assert_ne!(err.kind(), io::ErrorKind::InvalidInput);
    assert!(err.to_string().contains("join_and_fetch"), "{err}");

    // An empty buffer is invalid input, rejected before any of that.
    assert_eq!(
        provider.register_buffer(0, Vec::new()).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn registered_buffer_operations_check_before_touching_the_device() {
    // A region shared as u64s and a matching registered buffer —
    // with no registration made (none can be made here): everything
    // the checks reject never reaches the connection, and everything
    // they accept fails for want of it.
    let u64_region = region(8, 8, "u64");
    let mut buffer = RegisteredBuffer {
        group: 0,
        connection: Rc::new(RefCell::new(GroupConnection::empty())),
        generation: Cell::new(0),
        mr: RefCell::new(None),
        buf: vec![0u64; 4],
    };

    // More elements than the buffer holds.
    assert_eq!(
        u64_region
            .read_into_registered(0, 5, &mut buffer)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    // Beyond the region's end: 2 elements at element offset 511.
    assert_eq!(
        u64_region
            .read_into_registered(511, 2, &mut buffer)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    // A mismatched element layout, rejected like the typed reads.
    let u32_region = region(4, 4, "u32");
    assert_eq!(
        u32_region
            .read_into_registered(0, 2, &mut buffer)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    // The buffer belongs to another group.
    let mut other_group_region = region(8, 8, "u64");
    other_group_region.group = 1;
    assert_eq!(
        other_group_region
            .read_into_registered(0, 2, &mut buffer)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    // In bounds, matching layout, right group: the failure is for
    // want of the connection, not bad input.
    let err = u64_region
        .read_into_registered(0, 4, &mut buffer)
        .unwrap_err();
    assert_ne!(err.kind(), io::ErrorKind::InvalidInput);
    let err = u64_region.write_from_registered(0, 4, &buffer).unwrap_err();
    assert_ne!(err.kind(), io::ErrorKind::InvalidInput);
}
