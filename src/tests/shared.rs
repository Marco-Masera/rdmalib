use crate::meta::Message;
use crate::*;

fn provider() -> SharedMemoryProvider {
    SharedMemoryProvider::new(SharedMemoryProviderAddr::new(18515, 9125))
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
struct Reading {
    timestamp: u64,
    value: f32,
    flags: u32,
}

crate::impl_remote_safe!(Reading);

#[test]
fn register_assigns_sequential_ids() {
    let provider = provider();
    let a = provider.register(SharedMemoryRegionMetadata::new("heap", vec![0; 4]), false);
    let b = provider.register_typed("counters", vec![0u32; 4], false);
    // Same name, distinct ids — the id sequence is shared by the byte
    // and the typed entry points.
    assert_eq!((a.id(), b.id()), (0, 1));
}

#[test]
fn registering_a_taken_name_replaces_the_region() {
    let provider = provider();
    let old = provider.register(SharedMemoryRegionMetadata::new("heap", vec![0u8; 8]), false);
    // The fresher version of the region, under the same name.
    let new = provider.register_typed("heap", vec![0u64; 2], false);

    // The ids stay sequential and distinct...
    assert_eq!(new.id(), old.id() + 1);

    // ...and the catalog carries one region under the name: the
    // fresh one, as a served session's exchange would list it. (No
    // reader has been accepted into group 0, so the tuples message
    // is empty — the catalog is the replacement's observable.)
    let (catalog, tuples) = provider.shared.catalog_and_tuples(0).unwrap();
    let Message::Metadata { regions } = catalog else {
        unreachable!("the exchange's first message is the catalog");
    };
    let Message::Tuples { tuples, .. } = tuples else {
        unreachable!("the exchange's second message is the tuples");
    };
    assert_eq!(regions.len(), 1);
    assert_eq!(
        (
            regions[0].name.as_str(),
            regions[0].id,
            regions[0].elem_size,
            regions[0].size
        ),
        ("heap", new.id(), 8, 16)
    );
    assert!(tuples.is_empty());

    // The old registration's id is no longer served: unknown region.
    assert!(provider.get_shared_mr(old.id(), 0).unwrap().is_none());
}

#[test]
fn tuples_need_an_accepted_group() {
    let provider = provider();
    let handle = provider.register(
        SharedMemoryRegionMetadata::new("heap", vec![0u8; 4096]),
        false,
    );

    // No reader has been accepted into group 0, so no group exists
    // yet: no tuple is served. (Creating real tuples requires RDMA
    // hardware, exercised on the cluster machines: the tuple of a
    // region and group is the registration of the region's buffer in
    // the group's protection domain, shared by all of the group's
    // readers.)
    assert!(provider.get_shared_mr(handle.id(), 0).unwrap().is_none());
    assert!(provider.get_shared_mr(99, 0).unwrap().is_none());
}

#[test]
fn buffer_read_write_via_handle() {
    let provider = provider();
    let handle = provider.register(
        SharedMemoryRegionMetadata::new("heap", vec![1, 2, 3, 4]),
        false,
    );

    assert_eq!(*handle.borrow(), [1, 2, 3, 4]);
    handle.borrow_mut()[0] = 9;
    assert_eq!(*handle.borrow(), [9, 2, 3, 4]);
}

#[test]
fn provider_usable_while_buffer_borrowed() {
    let provider = provider();
    let a = provider.register(SharedMemoryRegionMetadata::new("a", vec![0; 8]), false);

    let mut buf = a.borrow_mut();
    buf[0] = 1;
    // Tuples are served without touching the buffers — their address
    // and size were captured at registration — so the provider keeps
    // working while the application holds a mutable borrow: it
    // registers regions and serves tuple lookups. (No reader has been
    // accepted, so no tuple is available yet.)
    let b = provider.register(SharedMemoryRegionMetadata::new("b", vec![0; 8]), false);
    assert!(provider.get_shared_mr(b.id(), 0).unwrap().is_none());
    assert_eq!(*b.borrow(), [0; 8]);
    drop(buf);

    assert_eq!(a.borrow()[0], 1);
}

#[test]
fn typed_regions_are_shared_without_copying() {
    let provider = provider();
    let readings = vec![
        Reading {
            timestamp: 1,
            value: 1.5,
            flags: 0,
        },
        Reading {
            timestamp: 2,
            value: 2.5,
            flags: 8,
        },
    ];
    let expected = readings.clone();
    let before = readings.as_ptr();

    let handle = provider.register_typed("readings", readings, false);

    // The Vec was moved, not copied: the same heap allocation.
    assert_eq!(handle.borrow().as_ptr(), before);
    assert_eq!(&*handle.borrow(), expected.as_slice());

    handle.borrow_mut()[1].value = 9.0;
    assert_eq!(handle.borrow()[1].value, 9.0);
}

#[test]
fn typed_regions_serve_tuples_like_byte_regions() {
    let provider = provider();
    let handle = provider.register_typed::<u32>("counters", vec![7, 7, 7, 7], false);

    // Tuples are built from the captured byte address and size, so a
    // 16-byte Vec of four u32s is served exactly like a byte region.
    // (No reader has been accepted into group 0, so no tuple exists.)
    assert!(provider.get_shared_mr(handle.id(), 0).unwrap().is_none());
}

#[test]
fn revocable_regions_serve_nothing_without_a_group() {
    let provider = provider();
    let handle = provider.register(
        SharedMemoryRegionMetadata::new("secret", vec![0u8; 512]),
        true,
    );
    let plain = provider.register(SharedMemoryRegionMetadata::new("plain", vec![0; 8]), false);

    // The flag is captured at registration, and nowhere else: the
    // revocable region's grants will be window bindings, the plain
    // one's registrations.
    assert!(provider.region_windowed(handle.id()));
    assert!(!provider.region_windowed(plain.id()));

    // No reader has been accepted into group 0, so no group — and no
    // binding — exists: the windowed path never posts a bind. (The
    // bind itself needs the group's connection, so it is exercised
    // only on hardware.)
    assert!(provider.get_shared_mr(handle.id(), 0).unwrap().is_none());
}

#[test]
fn revoking_without_a_grant_is_trivially_done() {
    let provider = provider();
    let handle = provider.register(
        SharedMemoryRegionMetadata::new("secret", vec![0u8; 512]),
        true,
    );

    // A group that never materialized a binding has no access at
    // all: revoking is a no-op, granting is left to the lazy binding
    // its next tuple request builds.
    provider.revoke_region(handle.id(), 0).unwrap();
    provider.grant_region(handle.id(), 0).unwrap();
    assert!(provider.get_shared_mr(handle.id(), 0).unwrap().is_none());
}

#[test]
#[should_panic(expected = "zero-sized")]
fn zero_sized_elements_are_rejected() {
    #[derive(Clone, Copy)]
    struct Empty;
    crate::impl_remote_safe!(Empty);

    let provider = provider();
    let _ = provider.register_typed("empty", vec![Empty; 3], false);
}
