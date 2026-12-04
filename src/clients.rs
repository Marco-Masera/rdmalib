//! Client side: handles to memory regions exported by a remote machine.
//!
//! [`RemoteMemorySession`] connects to a remote
//! [`SharedMemoryProvider`](crate::SharedMemoryProvider)
//! and hands out [`RemoteMemoryRegion`]s to read from and write to.
//! [`RemoteMemorySession::join_and_fetch`] runs a group's session over the
//! metadata channel — greeting, joining the group, connecting over
//! RDMA (which the remote accepts into the group's protection
//! domain), and receiving the region catalog and the group's tuples.
//!
//! No data operation registers memory per call: registering and
//! deregistering cost kernel round trips and page pinning, an order
//! of magnitude more than the operation itself. Instead, every group
//! connection owns a registered **staging pool** (sized by
//! [`RemoteMemorySession::with_staging_capacity`]) that the byte and
//! typed paths bounce through — one local copy per operation, in
//! pool-sized chunks for larger ones — and small writes travel
//! inline, straight out of the caller's memory, needing nothing at
//! all. The zero-copy path is a buffer registered once for the
//! group, a [`RegisteredBuffer`]: reads and writes through it touch
//! neither the pool nor the registration path.

use std::any::{Any, type_name};
use std::cell::{Cell, Ref, RefCell};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io;
use std::mem::{align_of, size_of};
use std::rc::Rc;
use std::time::Instant;

use crate::RemoteSafe;
use crate::meta::{Channel, Message, PROTOCOL_VERSION, RegionDesc, TupleDesc};
use crate::rdma;

/// Default capacity of a group connection's staging pool, in bytes:
/// 1 MiB. Operations larger than the pool travel in pool-sized
/// chunks; a reader that knows it will issue larger operations can
/// raise the capacity with
/// [`RemoteMemorySession::with_staging_capacity`] or
/// [`RemoteMemorySession::set_staging_capacity`].
const DEFAULT_STAGING_CAPACITY: usize = 1 << 20;

/// A staging capacity to use: at least one byte (an empty pool
/// cannot be registered) and at most what one RDMA operation can
/// address (the scatter entry length is 32-bit).
fn clamp_staging_capacity(bytes: usize) -> usize {
    bytes.clamp(1, u32::MAX as usize)
}

/// The error a data operation reports when its group has no RDMA
/// connection: a session — a successful
/// [`RemoteMemorySession::join_and_fetch`] — is a prerequisite.
fn no_connection() -> io::Error {
    io::Error::other(
        "the group has no RDMA connection: a successful join_and_fetch is required first",
    )
}

/// The error a lookup reports when its group has never run a
/// session: a successful
/// [`RemoteMemorySession::join_and_fetch`] is a prerequisite.
fn no_session() -> io::Error {
    io::Error::other(
        "the group has no session: a successful join_and_fetch is required first",
    )
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg.into())
}

/// Data used to reach a remote machine running a memory provider.
///
/// Built by the client and handed to [`RemoteMemorySession::new`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct RemoteMemoryProviderAddr {
    /// Address of the remote machine (IP or hostname).
    pub address: String,
    /// RDMA port the remote memory provider serves memory on.
    pub rdma_port: u16,
    /// TCP port the remote uses for the metadata exchange.
    pub tcp_port: u16,
}

impl RemoteMemoryProviderAddr {
    /// Describe a remote memory provider by address and ports.
    pub fn new(address: impl Into<String>, rdma_port: u16, tcp_port: u16) -> Self {
        Self {
            address: address.into(),
            rdma_port,
            tcp_port,
        }
    }
}

/// Handle to the memory regions exported by a remote machine.
///
/// Constructed from a [`RemoteMemoryProviderAddr`];
/// [`Self::join_and_fetch`] runs a group's session with the remote — the RDMA
/// connection of the group is established as part of it, so nothing
/// connects until the first join_and_fetch, keeping construction
/// infallible.
#[derive(Debug)]
pub struct RemoteMemorySession {
    /// Where to reach the remote machine.
    addr: RemoteMemoryProviderAddr,
    /// The metadata channels by group, opened by the group's first
    /// [`Self::join_and_fetch`] and kept open for re-requests over
    /// them. A group with no entry is in the fresh-session state —
    /// never joined, or its channel dropped by a failed exchange or
    /// by [`Self::reconnect`] — so the next [`Self::join_and_fetch`]
    /// runs the whole session again.
    pub(crate) channels: RefCell<HashMap<u32, Channel>>,
    /// The connection slots by group, created by the group's first
    /// [`Self::join_and_fetch`] and shared with the region handles
    /// handed out for the group.
    pub(crate) connections: RefCell<HashMap<u32, Rc<RefCell<GroupConnection>>>>,
    /// The region cache by name: the remote's regions as its
    /// exchanges catalog them, each with the per-group bindings the
    /// served sessions fetched. [`Self::find_remote_by_name`] reads
    /// it; [`Self::join_and_fetch`] refills it.
    pub(crate) regions: RefCell<HashMap<String, RegionEntry>>,
    /// The staging-pool capacity of the group connections, applied
    /// when a group's pool is (re)created; see
    /// [`Self::set_staging_capacity`].
    staging_capacity: Cell<usize>,
}

/// A span of a staging pool, handed to one operation: the bytes
/// `start..start + len` of the pool's buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Slot {
    pub(crate) start: usize,
    pub(crate) len: usize,
}

/// The allocator of a staging pool's spans: first fit over the free
/// spans, kept sorted by start and coalesced on free, so operations
/// in flight at once each own a disjoint span, and completions in
/// any order give their spans back.
///
/// Pure bookkeeping — no memory of its own — so it is testable
/// without a device.
#[derive(Debug)]
pub(crate) struct StagingAlloc {
    /// The free spans, as `(start, len)`, sorted by start, never
    /// adjacent (adjacent spans are merged) and never empty.
    free: Vec<(usize, usize)>,
    capacity: usize,
}

impl StagingAlloc {
    /// An allocator over a pool of `capacity` bytes, all free.
    pub(crate) fn new(capacity: usize) -> Self {
        let free = if capacity == 0 { vec![] } else { vec![(0, capacity)] };
        Self { free, capacity }
    }

    /// The pool's size, in bytes.
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// A span of exactly `len` bytes, the lowest that fits, or `None`
    /// if no free span is that large. `len` must be non-zero.
    pub(crate) fn alloc(&mut self, len: usize) -> Option<Slot> {
        debug_assert!(len > 0, "zero-length staging slots are never handed out");
        let i = self.free.iter().position(|&(_, free)| free >= len)?;
        let (start, free) = self.free[i];
        if free == len {
            self.free.remove(i);
        } else {
            self.free[i] = (start + len, free - len);
        }
        Some(Slot { start, len })
    }

    /// Give `slot` back, merging it with its free neighbors.
    pub(crate) fn free(&mut self, slot: Slot) {
        let i = self.free.partition_point(|&(start, _)| start < slot.start);
        debug_assert!(
            i == 0 || self.free[i - 1].0 + self.free[i - 1].1 <= slot.start,
            "slot freed twice or overlapping a free span"
        );
        let merges_prev = i > 0 && self.free[i - 1].0 + self.free[i - 1].1 == slot.start;
        let merges_next = i < self.free.len() && slot.start + slot.len == self.free[i].0;
        match (merges_prev, merges_next) {
            (true, true) => {
                self.free[i - 1].1 += slot.len + self.free[i].1;
                self.free.remove(i);
            }
            (true, false) => self.free[i - 1].1 += slot.len,
            (false, true) => self.free[i] = (slot.start, slot.len + self.free[i].1),
            (false, false) => self.free.insert(i, (slot.start, slot.len)),
        }
    }

    /// The largest span one allocation could get right now.
    pub(crate) fn largest_free(&self) -> usize {
        self.free.iter().map(|&(_, len)| len).max().unwrap_or(0)
    }

    /// Whether no span is handed out.
    pub(crate) fn is_idle(&self) -> bool {
        self.capacity == 0 || self.free == [(0, self.capacity)]
    }
}

/// One group connection's staging pool: a buffer registered in the
/// connection's protection domain once, on first use, and shared by
/// every unregistered read and write through the connection — each
/// operation in flight owns a disjoint [`Slot`] of it, handed out by
/// the pool's [`StagingAlloc`] and given back once the operation is
/// done with it. This is what keeps steady-state operations off the
/// registration path: registering and deregistering per operation
/// costs kernel round trips and page pinning — tens of microseconds
/// against the ~2 µs of the operation itself — and the pool pays it
/// once per connection.
#[derive(Debug)]
pub(crate) struct Staging {
    /// The registration, in the connection's protection domain;
    /// declared first so it is dropped — deregistered — before the
    /// buffer it pins.
    pub(crate) mr: rdma::MemoryRegion,
    /// The staging buffer. Never resized or moved after the
    /// registration pins its address.
    pub(crate) buf: Vec<u8>,
    /// Which spans of `buf` operations own.
    pub(crate) alloc: StagingAlloc,
}

/// The RDMA connection of one group: established by the group's
/// session, read by the group's regions, and the owner of the
/// staging pool those regions' unregistered reads and writes bounce
/// through.
#[derive(Debug)]
pub(crate) struct GroupConnection {
    /// The staging pool, created lazily by the first unregistered
    /// read or write through this connection (inline writes never
    /// need it). Declared before `connection` so the pool — its
    /// registration — is dropped while the connection, owner of the
    /// protection domain it is registered in, is still alive.
    pub(crate) staging: Option<Staging>,
    pub(crate) connection: Option<rdma::Connection>,
    /// The capacity the pool is created with, from the provider's
    /// configuration at creation time. A pool of another size is
    /// replaced by the first allocation that finds it idle.
    pub(crate) capacity: usize,
    /// Bumped whenever the connection is replaced (by a fresh session
    /// in [`RemoteMemorySession::join_and_fetch`]): the staging pool is
    /// dropped with the old connection, registered buffers see the
    /// bump and re-register into the new connection's domain, and
    /// [`Pending`] operations of the old connection finish as
    /// `ConnectionReset`.
    pub(crate) generation: u32,
    /// Slots of operations nobody waits for any more (their wait
    /// timed out): each is given back once its work request's
    /// completion has been polled — until then the device may still
    /// write into it.
    pub(crate) abandoned: Vec<(u64, Slot)>,
    /// Registered buffers of abandoned owned operations
    /// ([`OwnedPending`]), parked under their work request until its
    /// completion has been polled — until then the device may still
    /// write into them. Type-erased: any `RegisteredBuffer<T>`.
    pub(crate) parked: Vec<(u64, Box<dyn Any>)>,
}

impl GroupConnection {
    /// A slot no session has filled yet: reads through it fail — a
    /// successful [`RemoteMemorySession::join_and_fetch`] of the group is
    /// needed first.
    pub(crate) fn empty() -> Self {
        Self::with_capacity(DEFAULT_STAGING_CAPACITY)
    }

    /// An empty slot whose staging pool, once created, holds
    /// `capacity` bytes.
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            staging: None,
            connection: None,
            capacity: clamp_staging_capacity(capacity),
            generation: 0,
            abandoned: Vec::new(),
            parked: Vec::new(),
        }
    }

    /// The connection, or an error explaining why there is none.
    pub(crate) fn get(&self) -> io::Result<&rdma::Connection> {
        self.connection.as_ref().ok_or_else(no_connection)
    }

    /// Create the staging pool: a `capacity`-byte buffer registered
    /// in the connection's protection domain, once per connection.
    pub(crate) fn create_staging(
        connection: &rdma::Connection,
        capacity: usize,
    ) -> io::Result<Staging> {
        let buf = vec![0u8; capacity];
        let mr = connection.register_addr(buf.as_ptr() as u64, buf.len())?;
        Ok(Staging {
            mr,
            buf,
            alloc: StagingAlloc::new(capacity),
        })
    }

    /// The staging pool, created now if this is the connection's
    /// first staged operation — or re-created at the configured
    /// capacity if it has another size and no operation owns a span
    /// of it.
    fn staging(&mut self) -> io::Result<&mut Staging> {
        let conn = self.connection.as_ref().ok_or_else(no_connection)?;
        if self
            .staging
            .as_ref()
            .is_some_and(|stage| stage.buf.len() != self.capacity && stage.alloc.is_idle())
        {
            self.staging = None;
        }
        if self.staging.is_none() {
            self.staging = Some(Self::create_staging(conn, self.capacity)?);
        }
        Ok(self.staging.as_mut().expect("the staging pool was just created"))
    }

    /// Give back the slots of abandoned operations whose completions
    /// have been polled since, and release the parked buffers of
    /// those operations.
    fn sweep(&mut self) {
        if !self.parked.is_empty() {
            if let Some(conn) = self.connection.as_ref() {
                self.parked.retain(|(wr_id, _)| conn.is_outstanding(*wr_id));
            }
        }
        let Self {
            staging,
            connection,
            abandoned,
            ..
        } = self;
        let (Some(conn), Some(stage)) = (connection.as_ref(), staging.as_mut()) else {
            return;
        };
        abandoned.retain(|&(wr_id, slot)| {
            let outstanding = conn.is_outstanding(wr_id);
            if !outstanding {
                stage.alloc.free(slot);
            }
            outstanding
        });
    }

    /// Drain the completions the connection holds right now (one
    /// batch, without blocking) into its work request table, and give
    /// back the slots of abandoned operations that completed. Returns
    /// how many completions were drained.
    pub(crate) fn poll(&mut self) -> io::Result<usize> {
        let drained = self.get()?.poll()?;
        self.sweep();
        Ok(drained)
    }

    /// Give `slot` back to the staging pool.
    pub(crate) fn free_slot(&mut self, slot: Slot) {
        if let Some(stage) = self.staging.as_mut() {
            stage.alloc.free(slot);
        }
    }

    /// The bytes of `slot` in the staging pool.
    pub(crate) fn slot_bytes(&self, slot: Slot) -> &[u8] {
        let stage = self
            .staging
            .as_ref()
            .expect("a slot is only held while its staging pool exists");
        &stage.buf[slot.start..slot.start + slot.len]
    }

    /// A staging slot of at most `want` bytes for one chunk of a
    /// synchronous operation: the largest free span when the pool
    /// cannot fit `want` whole. A pool fully owned by pending
    /// operations is polled once for completions that free some; if
    /// none does, the chunk fails with `WouldBlock`.
    fn alloc_chunk(&mut self, want: usize) -> io::Result<Slot> {
        self.staging()?;
        self.sweep();
        let mut largest = self.staging()?.alloc.largest_free();
        if largest == 0 {
            self.poll()?;
            largest = self.staging()?.alloc.largest_free();
        }
        if largest == 0 {
            return Err(staging_full());
        }
        let len = want.min(largest);
        Ok(self.staging()?.alloc.alloc(len).expect("a span of that size is free"))
    }

    /// A staging slot of exactly `len` bytes for a submitted
    /// operation: `InvalidInput` if the pool could never fit it,
    /// `WouldBlock` if pending operations own too much of it right
    /// now.
    fn alloc_exact(&mut self, len: usize) -> io::Result<Slot> {
        let capacity = self.staging()?.alloc.capacity();
        if len > capacity {
            return Err(invalid(format!(
                "a submitted operation of {len} bytes exceeds the staging pool of {capacity} bytes: \
                 use a RegisteredBuffer, the blocking method (which chunks), or a larger pool"
            )));
        }
        self.sweep();
        if let Some(slot) = self.staging()?.alloc.alloc(len) {
            return Ok(slot);
        }
        self.poll()?;
        self.staging()?.alloc.alloc(len).ok_or_else(staging_full)
    }

    /// After a failed wait on `wr_id`, settle its `slot`: given back
    /// if the request is over, parked until its completion if the
    /// device may still write into it.
    fn settle_failed(&mut self, wr_id: u64, slot: Slot) {
        let outstanding = self
            .connection
            .as_ref()
            .is_some_and(|conn| conn.is_outstanding(wr_id));
        if outstanding {
            self.abandoned.push((wr_id, slot));
        } else {
            self.free_slot(slot);
        }
    }

    /// Post a read of `len` bytes at `remote_addr` of the remote
    /// machine, accessed with `rkey`, into a fresh staging slot of
    /// exactly that size, without waiting: returns its work request
    /// id and the slot, owned by the operation until it is finished.
    pub(crate) fn submit_staged_read(
        &mut self,
        len: usize,
        remote_addr: u64,
        rkey: u32,
    ) -> io::Result<(u64, Slot)> {
        self.get()?;
        if len == 0 {
            return Err(invalid("cannot read zero bytes"));
        }
        let slot = self.alloc_exact(len)?;
        let stage = self.staging.as_ref().expect("the slot's pool exists");
        let posted = self
            .get()?
            .post_read(&stage.mr, slot.start, remote_addr, rkey, len);
        match posted {
            Ok(wr_id) => Ok((wr_id, slot)),
            Err(e) => {
                self.free_slot(slot);
                Err(e)
            }
        }
    }

    /// Post a write of the `len` readable bytes at `src` to
    /// `remote_addr` of the remote machine, accessed with `rkey`,
    /// without waiting: returns its work request id and the staging
    /// slot it owns until it is finished — none for a write within
    /// the inline budget, which travels straight from `src`. Either
    /// way `src` is free again once this returns: the payload is
    /// copied into the slot, or into the request, before posting.
    ///
    /// # Safety
    ///
    /// The caller guarantees `len` readable bytes at `src` for the
    /// duration of the call.
    pub(crate) fn submit_staged_write(
        &mut self,
        src: *const u8,
        len: usize,
        remote_addr: u64,
        rkey: u32,
    ) -> io::Result<(u64, Option<Slot>)> {
        let conn = self.get()?;
        if len == 0 {
            return Err(invalid("cannot write zero bytes"));
        }
        if len <= conn.inline_cap() {
            let wr_id = conn.post_write_inline(src as u64, remote_addr, rkey, len)?;
            return Ok((wr_id, None));
        }
        let slot = self.alloc_exact(len)?;
        let stage = self.staging.as_mut().expect("the slot's pool exists");
        // SAFETY: the caller's `src` spans `len` readable bytes, and
        // the slot is `len` bytes of the pool this operation owns.
        unsafe {
            std::ptr::copy_nonoverlapping(src, stage.buf.as_mut_ptr().add(slot.start), len)
        };
        let stage = self.staging.as_ref().expect("the slot's pool exists");
        let posted = self
            .get()?
            .post_write(&stage.mr, slot.start, remote_addr, rkey, len);
        match posted {
            Ok(wr_id) => Ok((wr_id, Some(slot))),
            Err(e) => {
                self.free_slot(slot);
                Err(e)
            }
        }
    }

    /// Read `len` bytes at `remote_addr` of the remote machine,
    /// accessed with `rkey`, into the `len` writable bytes at `dst`,
    /// and wait for it.
    ///
    /// The read lands in the staging pool and is copied to `dst`, in
    /// chunks when `len` exceeds the free span of the pool — which
    /// pending submitted operations may share.
    ///
    /// # Safety
    ///
    /// The caller guarantees `len` writable bytes at `dst` for the
    /// duration of the call.
    pub(crate) fn read_into_ptr(
        &mut self,
        dst: *mut u8,
        len: usize,
        remote_addr: u64,
        rkey: u32,
    ) -> io::Result<()> {
        // No connection first, then the zero-length rejection the low
        // level layer applies — the failure order of the operations
        // before the staging pool existed.
        self.get()?;
        if len == 0 {
            return Err(invalid("cannot read zero bytes"));
        }
        let mut done = 0;
        while done < len {
            let slot = self.alloc_chunk(len - done)?;
            let stage = self.staging.as_ref().expect("the slot's pool exists");
            let conn = self.get()?;
            let outcome = conn
                .post_read(&stage.mr, slot.start, remote_addr + done as u64, rkey, slot.len)
                .and_then(|wr_id| {
                    conn.wait(wr_id, "read")
                        .map_err(|e| io::Error::new(e.kind(), WaitFailed { wr_id, cause: e }))
                });
            if let Err(e) = outcome {
                return Err(self.chunk_failed(slot, e));
            }
            // SAFETY: the caller's `dst` spans `len` writable bytes,
            // and the read just filled the slot's `slot.len` bytes.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    self.slot_bytes(slot).as_ptr(),
                    dst.add(done),
                    slot.len,
                )
            };
            self.free_slot(slot);
            done += slot.len;
        }
        Ok(())
    }

    /// Write the `len` readable bytes at `src` to `remote_addr` of
    /// the remote machine, accessed with `rkey`, and wait for it.
    ///
    /// Writes within the connection's inline budget travel straight
    /// from the caller's memory — no registration, no copy; larger
    /// ones copy through the staging pool, in chunks when `len`
    /// exceeds its free span.
    ///
    /// # Safety
    ///
    /// The caller guarantees `len` readable bytes at `src` for the
    /// duration of the call.
    pub(crate) fn write_from_ptr(
        &mut self,
        src: *const u8,
        len: usize,
        remote_addr: u64,
        rkey: u32,
    ) -> io::Result<()> {
        let conn = self.get()?;
        if len == 0 {
            return Err(invalid("cannot write zero bytes"));
        }
        // Inline: the device reads the payload out of the caller's
        // memory while the write is posted.
        if len <= conn.inline_cap() {
            return conn.write_inline(src as u64, remote_addr, rkey, len);
        }
        let mut done = 0;
        while done < len {
            let slot = self.alloc_chunk(len - done)?;
            let stage = self.staging.as_mut().expect("the slot's pool exists");
            // SAFETY: the caller's `src` spans `len` readable bytes,
            // and the slot is `slot.len` bytes of the pool.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    src.add(done),
                    stage.buf.as_mut_ptr().add(slot.start),
                    slot.len,
                )
            };
            let stage = self.staging.as_ref().expect("the slot's pool exists");
            let conn = self.get()?;
            let outcome = conn
                .post_write(&stage.mr, slot.start, remote_addr + done as u64, rkey, slot.len)
                .and_then(|wr_id| {
                    conn.wait(wr_id, "write")
                        .map_err(|e| io::Error::new(e.kind(), WaitFailed { wr_id, cause: e }))
                });
            if let Err(e) = outcome {
                return Err(self.chunk_failed(slot, e));
            }
            self.free_slot(slot);
            done += slot.len;
        }
        Ok(())
    }

    /// A chunk's post or wait failed: settle its slot — parked if the
    /// device may still use it (a wait that gave up), given back
    /// otherwise — and return the error the caller sees, unwrapped
    /// from the [`WaitFailed`] marker.
    fn chunk_failed(&mut self, slot: Slot, e: io::Error) -> io::Error {
        if !e.get_ref().is_some_and(|inner| inner.is::<WaitFailed>()) {
            // The post itself failed: nothing reached the device.
            self.free_slot(slot);
            return e;
        }
        let wait = e
            .into_inner()
            .and_then(|inner| inner.downcast::<WaitFailed>().ok())
            .expect("the marker was just seen");
        self.settle_failed(wait.wr_id, slot);
        wait.cause
    }
}

/// A wait on work request `wr_id` failed with `cause`: the marker
/// [`GroupConnection::chunk_failed`] tells a failed wait — whose
/// slot the device may still be using — from a failed post by.
#[derive(Debug)]
struct WaitFailed {
    wr_id: u64,
    cause: io::Error,
}

impl fmt::Display for WaitFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.cause.fmt(f)
    }
}

impl std::error::Error for WaitFailed {}

/// The error a submitted staged operation reports when pending
/// operations own too much of the staging pool for it right now.
fn staging_full() -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        "the staging pool is held by pending operations: finish some first",
    )
}

/// The error a [`Pending`] operation reports when its connection was
/// replaced while it was in flight.
fn connection_replaced() -> io::Error {
    io::Error::new(
        io::ErrorKind::ConnectionReset,
        "the group's connection was replaced while the operation was in flight",
    )
}

/// An operation in flight: posted to the device, its outcome not yet
/// collected.
///
/// Returned by the `submit_*` methods of [`RemoteMemoryRegion`];
/// collect the outcome — `R`, the same value the blocking counterpart
/// returns — with [`Self::wait`], or many at once with [`wait_all`].
/// Operations submitted back to back are in flight together: the
/// device runs them in parallel, and one wait collects them all.
///
/// The handle borrows what the operation writes into or reads from
/// (`'a`) until it is collected. Dropping it uncollected waits for
/// the operation's completion — bounded by the library's 10-second
/// completion timeout — and discards the outcome, so a dropped
/// handle never leaves the device using memory the caller got back.
/// (Leaking it with `mem::forget` is safe but leaks its share of the
/// staging pool; for a registered buffer, the device may still be
/// using the buffer after the borrow ends.)
#[must_use = "an operation's outcome is only known once it is collected with `wait` or `wait_all`"]
pub struct Pending<'a, R> {
    /// The connection slot the operation was posted through.
    connection: Rc<RefCell<GroupConnection>>,
    /// Its work request.
    wr_id: u64,
    /// The connection generation it was posted under: a replaced
    /// connection knows nothing of the request.
    generation: u32,
    /// The staging slot it owns, if it is staged.
    slot: Option<Slot>,
    /// Turns the completed operation into its value, given the slot's
    /// bytes (empty for an unstaged operation); `None` once the
    /// outcome was collected or abandoned.
    finish: Option<Box<dyn FnOnce(&[u8]) -> R + 'a>>,
    /// When the operation's completion timeout started: read at the
    /// first periodic clock check (the 128th poll), not at the post —
    /// a clock read per post is latency-path cost, and the timeout is
    /// 10 seconds, so starting it a few polls late is immaterial.
    /// `None` until then.
    started: Option<Instant>,
    /// The polls so far: the clock is only read every so often.
    polls: u32,
}

/// What one step of [`Pending::step`] found.
enum Step<R> {
    /// The operation completed (or its connection was replaced): its
    /// outcome.
    Completed(io::Result<R>),
    /// The operation was given up — a failed poll of its connection,
    /// or the completion timeout — and may still be outstanding.
    Abandoned(io::Error),
}

impl<'a, R> Pending<'a, R> {
    fn new(
        connection: Rc<RefCell<GroupConnection>>,
        wr_id: u64,
        generation: u32,
        slot: Option<Slot>,
        finish: Box<dyn FnOnce(&[u8]) -> R + 'a>,
    ) -> Self {
        Self {
            connection,
            wr_id,
            generation,
            slot,
            finish: Some(finish),
            started: None,
            polls: 0,
        }
    }

    /// One non-blocking step: collect the outcome if its completion is
    /// in; otherwise poll the connection once and, if that drained
    /// anything, try again; give up
    /// once the completion timeout is over — counted from the first
    /// clock check, 128 polls after the post (see `started`).
    /// `None`: still in flight.
    fn step(&mut self) -> Option<Step<R>> {
        if let Some(result) = self.try_collect() {
            return Some(Step::Completed(result));
        }
        let polled = self.connection.borrow_mut().poll();
        match polled {
            Err(e) => {
                self.abandon();
                return Some(Step::Abandoned(e));
            }
            // An empty poll brought nothing in: no second look.
            Ok(0) => {}
            Ok(_) => {
                if let Some(result) = self.try_collect() {
                    return Some(Step::Completed(result));
                }
            }
        }
        self.polls = self.polls.wrapping_add(1);
        if self.polls & 127 == 0 {
            match self.started {
                None => self.started = Some(Instant::now()),
                Some(started) if started.elapsed() >= rdma::POLL_TIMEOUT => {
                    self.abandon();
                    return Some(Step::Abandoned(timed_out()));
                }
                Some(_) => {}
            }
        }
        None
    }

    /// Check on the operation once, without waiting: its outcome if
    /// it is over, `None` while it is in flight. Never loops — call it
    /// again later, interleaved with other work (e.g. polling other
    /// operations).
    ///
    /// Each call that finds the operation in flight polls its
    /// connection once. The library's completion timeout (10 seconds)
    /// runs from the operation's first polls (its clock starts at the
    /// 128th): past it, the outcome is `TimedOut`.
    ///
    /// # Panics
    ///
    /// If called again after it returned the outcome.
    pub fn poll(&mut self) -> Option<io::Result<R>> {
        assert!(
            self.finish.is_some(),
            "Pending::poll called after the outcome was collected"
        );
        match self.step()? {
            Step::Completed(result) => Some(result),
            Step::Abandoned(e) => Some(Err(e)),
        }
    }

    /// Collect the outcome if the operation's completion has been
    /// polled; `None` while it is in flight. Must not be called once
    /// the outcome was collected.
    fn try_collect(&mut self) -> Option<io::Result<R>> {
        let mut gc = self.connection.borrow_mut();
        if gc.generation != self.generation || gc.connection.is_none() {
            // The slot went with the old connection's pool.
            self.slot = None;
            self.finish = None;
            return Some(Err(connection_replaced()));
        }
        let outcome = gc.get().ok()?.take(self.wr_id)?;
        let finish = self.finish.take().expect("the outcome is collected once");
        let result = match outcome {
            Ok(()) => {
                let bytes = match self.slot {
                    Some(slot) => gc.slot_bytes(slot),
                    None => &[],
                };
                Ok(finish(bytes))
            }
            Err(e) => Err(e),
        };
        if let Some(slot) = self.slot.take() {
            gc.free_slot(slot);
        }
        Some(result)
    }

    /// Give up on the operation: its slot is parked until the
    /// completion arrives, and the completion is dropped.
    fn abandon(&mut self) {
        self.finish = None;
        let mut gc = self.connection.borrow_mut();
        if gc.generation != self.generation {
            self.slot = None;
            return;
        }
        if let Ok(conn) = gc.get() {
            conn.abandon(self.wr_id);
        }
        if let Some(slot) = self.slot.take() {
            gc.settle_failed(self.wr_id, slot);
        }
    }

    /// Whether the operation is over — its outcome ready to collect
    /// without waiting. Polls the connection once.
    pub fn is_complete(&self) -> bool {
        let mut gc = self.connection.borrow_mut();
        if gc.generation != self.generation {
            return true;
        }
        // A failed poll leaves the outcome to `wait`, which reports it.
        let _ = gc.poll();
        gc.get().map_or(true, |conn| !conn.is_outstanding(self.wr_id))
    }

    /// Wait for the operation and return its outcome — what the
    /// blocking counterpart of the `submit_*` method returns.
    ///
    /// Fails with `TimedOut` if the device reports no completion
    /// within the library's completion timeout (10 seconds).
    pub fn wait(mut self) -> io::Result<R> {
        self.wait_inner()
    }

    fn wait_inner(&mut self) -> io::Result<R> {
        let deadline = Instant::now() + rdma::POLL_TIMEOUT;
        let mut polls: u32 = 0;
        loop {
            if let Some(result) = self.try_collect() {
                return result;
            }
            let polled = self.connection.borrow_mut().poll();
            if let Err(e) = polled {
                self.abandon();
                return Err(e);
            }
            // The clock is only read every so often (see
            // `rdma::Connection::wait`).
            polls = polls.wrapping_add(1);
            if polls & 127 == 0 && Instant::now() >= deadline {
                self.abandon();
                return Err(timed_out());
            }
        }
    }
}

impl<R> Drop for Pending<'_, R> {
    fn drop(&mut self) {
        if self.finish.is_some() {
            let _ = self.wait_inner();
        }
    }
}

impl<R> fmt::Debug for Pending<'_, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pending")
            .field("wr_id", &self.wr_id)
            .field("generation", &self.generation)
            .field("slot", &self.slot)
            .field("collected", &self.finish.is_none())
            .finish()
    }
}

fn timed_out() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "timed out waiting for the RDMA operation's completion",
    )
}

/// Wait for every operation in `handles` and return their outcomes,
/// in the same order.
///
/// The operations are already in flight together — submitted back to
/// back, possibly through different connections and sessions — so
/// the wait costs the slowest of them, not their sum. Each pass polls
/// every distinct connection once, then collects whatever completed.
/// Operations still in flight after the library's completion timeout
/// (10 seconds) fail with `TimedOut`; a connection whose polling
/// fails fails the operations posted through it.
///
/// For operations with different result types, call it once per
/// type: every operation is in flight from its submission, so the
/// grouping costs no parallelism.
pub fn wait_all<'a, R>(handles: impl IntoIterator<Item = Pending<'a, R>>) -> Vec<io::Result<R>> {
    let mut handles: Vec<Pending<'a, R>> = handles.into_iter().collect();
    let mut results: Vec<Option<io::Result<R>>> = handles.iter().map(|_| None).collect();
    // The distinct connections, each polled once per pass.
    let mut connections: Vec<Rc<RefCell<GroupConnection>>> = Vec::new();
    for handle in &handles {
        if !connections.iter().any(|c| Rc::ptr_eq(c, &handle.connection)) {
            connections.push(Rc::clone(&handle.connection));
        }
    }
    let deadline = Instant::now() + rdma::POLL_TIMEOUT;
    let mut remaining = handles.len();
    let mut polls: u32 = 0;
    loop {
        for (handle, result) in handles.iter_mut().zip(results.iter_mut()) {
            if result.is_none() {
                if let Some(outcome) = handle.try_collect() {
                    *result = Some(outcome);
                    remaining -= 1;
                }
            }
        }
        if remaining == 0 {
            break;
        }
        for connection in &connections {
            let polled = connection.borrow_mut().poll();
            if let Err(e) = polled {
                // Fail every operation still waiting on this connection.
                for (handle, result) in handles.iter_mut().zip(results.iter_mut()) {
                    if result.is_none() && Rc::ptr_eq(&handle.connection, connection) {
                        handle.abandon();
                        *result = Some(Err(io::Error::new(e.kind(), e.to_string())));
                        remaining -= 1;
                    }
                }
            }
        }
        polls = polls.wrapping_add(1);
        if remaining > 0 && polls & 127 == 0 && Instant::now() >= deadline {
            for (handle, result) in handles.iter_mut().zip(results.iter_mut()) {
                if result.is_none() {
                    handle.abandon();
                    *result = Some(Err(timed_out()));
                }
            }
            break;
        }
    }
    results
        .into_iter()
        .map(|result| result.expect("every operation has an outcome"))
        .collect()
}

/// An operation on a [`RegisteredBuffer`] moved into it — submitted
/// by [`RemoteMemoryRegion::submit_read_into_owned`] or
/// [`RemoteMemoryRegion::submit_write_from_owned`]. Unlike
/// [`Pending`], it borrows nothing, so it can be stored next to the
/// buffer's owner and polled ([`Self::poll`]) between other work: the
/// building block of non-blocking clients.
///
/// The buffer comes back with the outcome ([`OwnedOutcome::Done`]),
/// failed completions included. Only an operation given up while it
/// may still be in flight — its connection's poll failed, or the
/// completion timeout ran out — keeps it ([`OwnedOutcome::Lost`]):
/// the buffer is parked in the connection until the device is done
/// with it, then dropped.
///
/// Dropping the handle uncollected waits for the completion, as
/// [`Pending`] does, then drops the buffer.
#[must_use = "an owned operation returns its buffer only through `poll` or `wait`"]
pub struct OwnedPending<T: RemoteSafe> {
    /// Declared first: dropped (waiting for the completion) before
    /// the buffer is.
    pending: Pending<'static, ()>,
    buffer: Option<RegisteredBuffer<T>>,
}

/// The outcome of an [`OwnedPending`] operation.
#[derive(Debug)]
pub enum OwnedOutcome<T: RemoteSafe> {
    /// The operation is over: its buffer, and its result — what the
    /// borrowing form's `wait` returns (a remote access error, a
    /// flush, a replaced connection's `ConnectionReset`…).
    Done(RegisteredBuffer<T>, io::Result<()>),
    /// The operation was given up while it may still be in flight (a
    /// failed poll, or the completion timeout): the buffer stays
    /// parked in the connection until the device is done with it.
    Lost(io::Error),
}

impl<T: RemoteSafe> OwnedPending<T> {
    fn new(buffer: RegisteredBuffer<T>, wr_id: u64, generation: u32) -> Self {
        Self {
            pending: Pending::new(
                Rc::clone(&buffer.connection),
                wr_id,
                generation,
                None,
                Box::new(|_: &[u8]| ()),
            ),
            buffer: Some(buffer),
        }
    }

    /// Check on the operation once, without waiting — as
    /// [`Pending::poll`]: its outcome if it is over, `None` while it
    /// is in flight. Never loops.
    ///
    /// # Panics
    ///
    /// If called again after it returned the outcome.
    pub fn poll(&mut self) -> Option<OwnedOutcome<T>> {
        assert!(
            self.buffer.is_some(),
            "OwnedPending::poll called after the outcome was collected"
        );
        let step = self.pending.step()?;
        let buffer = self.buffer.take().expect("checked above");
        match step {
            Step::Completed(result) => Some(OwnedOutcome::Done(buffer, result)),
            Step::Abandoned(e) => {
                self.park(buffer);
                Some(OwnedOutcome::Lost(e))
            }
        }
    }

    /// Wait for the operation and return its outcome.
    pub fn wait(mut self) -> OwnedOutcome<T> {
        loop {
            if let Some(outcome) = self.poll() {
                return outcome;
            }
        }
    }

    /// Hand an abandoned operation's buffer to its connection, which
    /// drops it once the request is no longer outstanding.
    fn park(&self, buffer: RegisteredBuffer<T>) {
        let mut gc = self.pending.connection.borrow_mut();
        let outstanding = gc.generation == self.pending.generation
            && gc
                .connection
                .as_ref()
                .is_some_and(|conn| conn.is_outstanding(self.pending.wr_id));
        if outstanding {
            gc.parked.push((self.pending.wr_id, Box::new(buffer)));
        } else {
            // Over, or its connection is gone: nothing writes into it.
            drop(gc);
            drop(buffer);
        }
    }
}

impl<T: RemoteSafe> fmt::Debug for OwnedPending<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnedPending")
            .field("pending", &self.pending)
            .field("buffer", &self.buffer)
            .finish()
    }
}

/// The session's cache entry for one region: the identity and
/// element layout the remote catalogs it under one name with, plus
/// the per-group bindings the served sessions fetched — one
/// [`GroupTuple`] per group the region is bound for.
#[derive(Debug)]
pub(crate) struct RegionEntry {
    /// Identifier of the region on the remote machine. A fresh id
    /// under a known name is a re-registration (the remote replaces
    /// a region registered under a taken name): the entry resets,
    /// dropping the bindings of the old registration.
    pub(crate) id: u32,
    /// `size_of` of the element type the region is shared as.
    pub(crate) elem_size: u32,
    /// `align_of` of the element type the region is shared as.
    pub(crate) elem_align: u32,
    /// `std::any::type_name` of the element type, for diagnostics.
    pub(crate) elem_type: String,
    /// The region's bindings by group.
    pub(crate) groups: HashMap<u32, GroupTuple>,
}

impl RegionEntry {
    /// The cache entry of a region as the exchange catalogued it:
    /// identity and element layout, no bindings yet.
    fn from_desc(region: &RegionDesc) -> Self {
        Self {
            id: region.id,
            elem_size: region.elem_size,
            elem_align: region.elem_align,
            elem_type: region.elem_type.clone(),
            groups: HashMap::new(),
        }
    }
}

/// A region's (remote_addr, size, rkey) tuple for one group, as
/// fetched by the group's session.
#[derive(Debug, Clone)]
pub(crate) struct GroupTuple {
    pub(crate) remote_addr: u64,
    pub(crate) size: usize,
    pub(crate) rkey: u32,
}

/// No region of a given name in the remote's catalog: the region
/// was never registered, or is no longer shared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegionNotFound {
    /// The name that was looked up.
    pub name: String,
}

impl fmt::Display for RegionNotFound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the remote catalog has no region named {:?}", self.name)
    }
}

impl std::error::Error for RegionNotFound {}

/// Why [`RemoteMemorySession::find_remote_by_name`] cannot hand out a
/// region: no region of that name in the catalog, or the region has
/// no binding for the group asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GetRegionError {
    /// No region catalogued under the name.
    NotFound(RegionNotFound),
    /// The region is catalogued but has no binding for the group —
    /// a [`RemoteMemorySession::join_and_fetch`] of the group
    /// materializes one.
    Unavailable { name: String, group: u32 },
}

impl fmt::Display for GetRegionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(error) => write!(f, "{error}"),
            Self::Unavailable { name, group } => write!(
                f,
                "region {name:?} has no binding for group {group}: a join_and_fetch of the group is needed first"
            ),
        }
    }
}

impl std::error::Error for GetRegionError {}

/// An active memory region on the remote machine, as returned by
/// [`RemoteMemorySession::find_remote_by_name`].
///
/// Reads and writes go through the RDMA connection of the region's
/// group — established by that group's
/// [`RemoteMemorySession::join_and_fetch`] — as bytes ([`Self::read`],
/// [`Self::read_into`], [`Self::write`]) or as elements of any
/// [`RemoteSafe`] type ([`Self::read_typed`], [`Self::read_into_typed`],
/// [`Self::write_typed`]), provided that is the type the sharing side
/// registered the region as. None of them register memory per call:
/// the byte and typed paths copy through the group connection's
/// staging pool (small writes skip even that and travel inline), and
/// the registered paths — [`Self::read_into_registered`] and
/// [`Self::write_from_registered`], with a [`RegisteredBuffer`] —
/// move data with no copy at all.
#[derive(Debug, Clone)]
pub struct RemoteMemoryRegion {
    /// The group's RDMA connection slot, shared with the provider's
    /// session for the group.
    pub(crate) connection: Rc<RefCell<GroupConnection>>,
    /// Address of the region in the remote machine's address space.
    pub remote_addr: u64,
    /// Size of the region, in bytes.
    pub size: usize,
    /// Remote key required to access the region with RDMA.
    pub rkey: u32,
    /// Group id this region belongs to (the group used at lookup time).
    pub group: u32,
    /// `size_of` of the element type the region is shared as.
    pub(crate) elem_size: u32,
    /// `align_of` of the element type the region is shared as.
    pub(crate) elem_align: u32,
    /// `std::any::type_name` of the element type, for diagnostics.
    pub(crate) elem_type: String,
}

impl RemoteMemoryRegion {
    /// Read `size` bytes starting at `offset` from the remote region,
    /// allocating and returning a new buffer with the data.
    ///
    /// The read must stay within the region: `offset + size` may not
    /// exceed the region's size. The data lands in the group
    /// connection's staging pool and is copied into the returned
    /// buffer; the zero-copy path — no staging, no copy — is
    /// [`Self::read_into_registered`] with a [`RegisteredBuffer`].
    pub fn read(&self, offset: u64, size: usize) -> io::Result<Vec<u8>> {
        if offset.saturating_add(size as u64) > self.size as u64 {
            return Err(invalid(format!(
                "read of {size} bytes at offset {offset} exceeds the region of {} bytes",
                self.size
            )));
        }
        let mut buffer = Vec::with_capacity(size);
        let mut slot = self.connection.borrow_mut();
        // SAFETY: `buffer`'s allocation spans `size` writable bytes
        // (its capacity).
        slot.read_into_ptr(
            buffer.as_mut_ptr(),
            size,
            self.remote_addr + offset,
            self.rkey,
        )?;
        // SAFETY: on success the device filled all `size` bytes of
        // the buffer, and every byte pattern is a valid `u8`.
        unsafe { buffer.set_len(size) };
        Ok(buffer)
    }

    /// Read `size` bytes starting at `offset` into the start of `buf`,
    /// overwriting its first `size` bytes without allocating new memory.
    ///
    /// `size` may not exceed `buf.len()`, and the read must stay within
    /// the region. The data is staged (see [`Self::read`]) and copied
    /// into `buf`.
    pub fn read_into(&self, offset: u64, size: usize, buf: &mut [u8]) -> io::Result<()> {
        if size > buf.len() {
            return Err(invalid(format!(
                "read of {size} bytes exceeds the buffer of {} bytes",
                buf.len()
            )));
        }
        if offset.saturating_add(size as u64) > self.size as u64 {
            return Err(invalid(format!(
                "read of {size} bytes at offset {offset} exceeds the region of {} bytes",
                self.size
            )));
        }
        let mut slot = self.connection.borrow_mut();
        // SAFETY: `buf` spans `size` (checked above) writable bytes.
        slot.read_into_ptr(buf.as_mut_ptr(), size, self.remote_addr + offset, self.rkey)
    }

    /// Read `count` elements starting at element `offset` from the
    /// remote region, allocating and returning a new `Vec` of them.
    ///
    /// `T` must be the element type the sharing side registered the
    /// region as: its size and alignment travel with the region, and a
    /// `T` that does not match fails here instead of reading garbage —
    /// though type identity across separately compiled applications
    /// still cannot be verified, only the layout. Both `offset` and
    /// `count` are in elements of `T`; the read must stay within the
    /// region. For byte offsets, use [`Self::read`].
    ///
    /// The data is staged (see [`Self::read`]) and copied into the
    /// returned buffer.
    pub fn read_typed<T: RemoteSafe>(&self, offset: u64, count: usize) -> io::Result<Vec<T>> {
        let (byte_offset, byte_len) = self.typed_span::<T>("read", offset, count)?;
        let mut buffer = Vec::with_capacity(count);
        let mut slot = self.connection.borrow_mut();
        // SAFETY: `buffer`'s allocation spans `count` elements of
        // `T` (its capacity) — `byte_len` writable bytes.
        slot.read_into_ptr(
            buffer.as_mut_ptr() as *mut u8,
            byte_len,
            self.remote_addr + byte_offset,
            self.rkey,
        )?;
        // SAFETY: on success the device filled all `byte_len` bytes
        // of the buffer, and every bit pattern is a valid `T` by the
        // `RemoteSafe` contract.
        unsafe { buffer.set_len(count) };
        Ok(buffer)
    }

    /// Read `buf.len()` elements starting at element `offset` into
    /// `buf`, without allocating new memory.
    ///
    /// The same `T`, bounds, and element-unit rules as
    /// [`Self::read_typed`]; a partial read is a shorter `buf` slice.
    /// The data is staged (see [`Self::read`]) and copied into `buf`.
    pub fn read_into_typed<T: RemoteSafe>(&self, offset: u64, buf: &mut [T]) -> io::Result<()> {
        let (byte_offset, byte_len) = self.typed_span::<T>("read", offset, buf.len())?;
        let mut slot = self.connection.borrow_mut();
        // SAFETY: `buf` is `buf.len()` valid `T`s — hence `byte_len`
        // writable bytes — and the engine treats it as raw memory
        // only.
        slot.read_into_ptr(
            buf.as_mut_ptr() as *mut u8,
            byte_len,
            self.remote_addr + byte_offset,
            self.rkey,
        )
    }

    /// Write `buf` to the remote region starting at byte `offset`,
    /// modifying the remote memory in place.
    ///
    /// The write must stay within the region: `offset + buf.len()` may
    /// not exceed the region's size. Writes within the connection's
    /// inline budget travel straight from `buf` — no registration, no
    /// copy; larger ones copy through the group connection's staging
    /// pool, in pool-sized chunks.
    pub fn write(&self, offset: u64, buf: &[u8]) -> io::Result<()> {
        if offset.saturating_add(buf.len() as u64) > self.size as u64 {
            return Err(invalid(format!(
                "write of {} bytes at offset {offset} exceeds the region of {} bytes",
                buf.len(),
                self.size
            )));
        }
        let mut slot = self.connection.borrow_mut();
        // SAFETY: `buf` spans `buf.len()` readable bytes.
        slot.write_from_ptr(
            buf.as_ptr(),
            buf.len(),
            self.remote_addr + offset,
            self.rkey,
        )
    }

    /// Write `buf` to the remote region starting at element `offset`,
    /// modifying the remote memory in place.
    ///
    /// The same `T` and element-unit rules as [`Self::read_typed`]:
    /// `T` must be the element type the sharing side registered the
    /// region as, and `offset` and `buf.len()` are in elements of `T`;
    /// the write must stay within the region. For byte offsets, use
    /// [`Self::write`].
    ///
    /// Small writes travel inline (see [`Self::write`]); larger ones
    /// are staged.
    pub fn write_typed<T: RemoteSafe>(&self, offset: u64, buf: &[T]) -> io::Result<()> {
        let (byte_offset, byte_len) = self.typed_span::<T>("write", offset, buf.len())?;
        let mut slot = self.connection.borrow_mut();
        // SAFETY: `buf` is `buf.len()` valid `T`s — hence `byte_len`
        // readable bytes — and the engine treats it as raw memory
        // only.
        slot.write_from_ptr(
            buf.as_ptr() as *const u8,
            byte_len,
            self.remote_addr + byte_offset,
            self.rkey,
        )
    }

    /// Read `count` elements starting at element `offset` from the
    /// remote region into the start of `buf`, a buffer registered for
    /// the region's group: zero-copy — the device writes straight
    /// into the buffer, with no staging step and no per-call
    /// registration.
    ///
    /// The same `T`, element-unit, and layout rules as
    /// [`Self::read_into_typed`]; `buf` must belong to the region's
    /// group and `count` may not exceed its length.
    pub fn read_into_registered<T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
        buf: &mut RegisteredBuffer<T>,
    ) -> io::Result<()> {
        self.submit_read_into_registered(offset, count, buf)?.wait()
    }

    /// Write the first `count` elements of `buf` to the remote region
    /// starting at element `offset`, modifying the remote memory in
    /// place: zero-copy, as [`Self::read_into_registered`] reads.
    ///
    /// The same `T`, element-unit, layout, group, and count rules as
    /// there. Small writes travel inline — the device reads the
    /// payload out of the buffer while the write is posted — which
    /// saves the device one trip to the buffer's memory.
    pub fn write_from_registered<T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
        buf: &RegisteredBuffer<T>,
    ) -> io::Result<()> {
        self.submit_write_from_registered(offset, count, buf)?.wait()
    }

    /// Submit the read [`Self::read`] performs, without waiting for
    /// it: the returned [`Pending`] yields the new buffer.
    ///
    /// The same checks as [`Self::read`], made before anything is
    /// posted. The data lands in a slot of the group connection's
    /// staging pool, which the operation owns until it is collected:
    /// a read larger than the pool fails with `InvalidInput` (the
    /// blocking [`Self::read`] chunks it instead), and one that does
    /// not fit beside the pool's other pending operations fails with
    /// `WouldBlock`.
    pub fn submit_read(&self, offset: u64, size: usize) -> io::Result<Pending<'static, Vec<u8>>> {
        if offset.saturating_add(size as u64) > self.size as u64 {
            return Err(invalid(format!(
                "read of {size} bytes at offset {offset} exceeds the region of {} bytes",
                self.size
            )));
        }
        self.submit_staged_read(self.remote_addr + offset, size, Box::new(|bytes: &[u8]| bytes.to_vec()))
    }

    /// Submit the read [`Self::read_into`] performs, without waiting
    /// for it: `buf` is filled when the [`Pending`] is collected.
    ///
    /// The same checks as [`Self::read_into`] and the same staging
    /// rules as [`Self::submit_read`].
    pub fn submit_read_into<'a>(
        &self,
        offset: u64,
        size: usize,
        buf: &'a mut [u8],
    ) -> io::Result<Pending<'a, ()>> {
        if size > buf.len() {
            return Err(invalid(format!(
                "read of {size} bytes exceeds the buffer of {} bytes",
                buf.len()
            )));
        }
        if offset.saturating_add(size as u64) > self.size as u64 {
            return Err(invalid(format!(
                "read of {size} bytes at offset {offset} exceeds the region of {} bytes",
                self.size
            )));
        }
        self.submit_staged_read(
            self.remote_addr + offset,
            size,
            Box::new(move |bytes: &[u8]| buf[..bytes.len()].copy_from_slice(bytes)),
        )
    }

    /// Submit the read [`Self::read_typed`] performs, without waiting
    /// for it: the returned [`Pending`] yields the new `Vec`.
    ///
    /// The same checks as [`Self::read_typed`] and the same staging
    /// rules as [`Self::submit_read`].
    pub fn submit_read_typed<T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
    ) -> io::Result<Pending<'static, Vec<T>>> {
        let (byte_offset, byte_len) = self.typed_span::<T>("read", offset, count)?;
        self.submit_staged_read(
            self.remote_addr + byte_offset,
            byte_len,
            Box::new(move |bytes: &[u8]| {
                let mut buffer = Vec::<T>::with_capacity(count);
                // SAFETY: `buffer`'s allocation spans `count` elements
                // of `T` — `bytes.len()` (the read's `byte_len`) bytes
                // — every one of which the copy initializes, and every
                // bit pattern is a valid `T` by the `RemoteSafe`
                // contract.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        bytes.as_ptr(),
                        buffer.as_mut_ptr() as *mut u8,
                        bytes.len(),
                    );
                    buffer.set_len(count);
                }
                buffer
            }),
        )
    }

    /// Submit the read [`Self::read_into_typed`] performs, without
    /// waiting for it: `buf` is filled when the [`Pending`] is
    /// collected.
    ///
    /// The same checks as [`Self::read_into_typed`] and the same
    /// staging rules as [`Self::submit_read`].
    pub fn submit_read_into_typed<'a, T: RemoteSafe>(
        &self,
        offset: u64,
        buf: &'a mut [T],
    ) -> io::Result<Pending<'a, ()>> {
        let (byte_offset, byte_len) = self.typed_span::<T>("read", offset, buf.len())?;
        self.submit_staged_read(
            self.remote_addr + byte_offset,
            byte_len,
            Box::new(move |bytes: &[u8]| {
                // SAFETY: `buf` is `buf.len()` valid `T`s — `bytes.len()`
                // writable bytes — and every bit pattern is a valid `T`
                // by the `RemoteSafe` contract.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        bytes.as_ptr(),
                        buf.as_mut_ptr() as *mut u8,
                        bytes.len(),
                    )
                }
            }),
        )
    }

    /// Submit the write [`Self::write`] performs, without waiting for
    /// it.
    ///
    /// The same checks as [`Self::write`], made before anything is
    /// posted. `buf` is not borrowed past this call: a write within
    /// the inline budget carries the payload in the request itself,
    /// and a larger one is copied into a staging slot — with the
    /// staging rules of [`Self::submit_read`].
    pub fn submit_write(&self, offset: u64, buf: &[u8]) -> io::Result<Pending<'static, ()>> {
        if offset.saturating_add(buf.len() as u64) > self.size as u64 {
            return Err(invalid(format!(
                "write of {} bytes at offset {offset} exceeds the region of {} bytes",
                buf.len(),
                self.size
            )));
        }
        // SAFETY: `buf` spans `buf.len()` readable bytes.
        self.submit_staged_write(buf.as_ptr(), buf.len(), self.remote_addr + offset)
    }

    /// Submit the write [`Self::write_typed`] performs, without
    /// waiting for it.
    ///
    /// The same checks as [`Self::write_typed`] and the same rules as
    /// [`Self::submit_write`].
    pub fn submit_write_typed<T: RemoteSafe>(
        &self,
        offset: u64,
        buf: &[T],
    ) -> io::Result<Pending<'static, ()>> {
        let (byte_offset, byte_len) = self.typed_span::<T>("write", offset, buf.len())?;
        // SAFETY: `buf` is `buf.len()` valid `T`s — `byte_len`
        // readable bytes.
        self.submit_staged_write(buf.as_ptr() as *const u8, byte_len, self.remote_addr + byte_offset)
    }

    /// Submit the zero-copy read [`Self::read_into_registered`]
    /// performs, without waiting for it: the device writes straight
    /// into `buf`, which the returned [`Pending`] borrows until it is
    /// collected.
    ///
    /// The same checks as [`Self::read_into_registered`], made before
    /// anything is posted. No staging is involved, so the pool sets
    /// no limit: only the connection's queue depth
    /// ([`crate::rdma::QUEUE_DEPTH`] operations in flight) does.
    pub fn submit_read_into_registered<'a, T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
        buf: &'a mut RegisteredBuffer<T>,
    ) -> io::Result<Pending<'a, ()>> {
        let (wr_id, generation) = self.post_read_registered(offset, count, buf)?;
        let connection = Rc::clone(&buf.connection);
        Ok(Pending::new(
            connection,
            wr_id,
            generation,
            None,
            // Holds the buffer's exclusive borrow until collection.
            Box::new(move |_: &[u8]| {
                let _ = buf;
            }),
        ))
    }

    /// Submit the zero-copy write [`Self::write_from_registered`]
    /// performs, without waiting for it: the device reads straight out
    /// of `buf`, which the returned [`Pending`] borrows until it is
    /// collected (a write within the inline budget is copied into the
    /// request at posting, but the borrow is kept all the same).
    ///
    /// The same checks as [`Self::write_from_registered`] and the same
    /// limits as [`Self::submit_read_into_registered`].
    pub fn submit_write_from_registered<'a, T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
        buf: &'a RegisteredBuffer<T>,
    ) -> io::Result<Pending<'a, ()>> {
        let (wr_id, generation) = self.post_write_registered(offset, count, buf)?;
        Ok(Pending::new(
            Rc::clone(&buf.connection),
            wr_id,
            generation,
            None,
            Box::new(move |_: &[u8]| {
                let _ = buf;
            }),
        ))
    }

    /// Submit the read [`Self::submit_read_into_registered`] performs,
    /// with the buffer moved into the operation instead of borrowed:
    /// the returned [`OwnedPending`] holds no borrow, so it can be
    /// kept anywhere — next to the buffer's former owner included —
    /// and polled later. The buffer comes back with the outcome.
    ///
    /// The same checks and limits as the borrowing form. A failed
    /// submission hands the buffer back with the error.
    pub fn submit_read_into_owned<T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
        buf: RegisteredBuffer<T>,
    ) -> Result<OwnedPending<T>, (io::Error, RegisteredBuffer<T>)> {
        match self.post_read_registered(offset, count, &buf) {
            Ok((wr_id, generation)) => Ok(OwnedPending::new(buf, wr_id, generation)),
            Err(e) => Err((e, buf)),
        }
    }

    /// Submit the write [`Self::submit_write_from_registered`]
    /// performs, with the buffer moved into the operation instead of
    /// borrowed: as [`Self::submit_read_into_owned`].
    pub fn submit_write_from_owned<T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
        buf: RegisteredBuffer<T>,
    ) -> Result<OwnedPending<T>, (io::Error, RegisteredBuffer<T>)> {
        match self.post_write_registered(offset, count, &buf) {
            Ok((wr_id, generation)) => Ok(OwnedPending::new(buf, wr_id, generation)),
            Err(e) => Err((e, buf)),
        }
    }

    /// Post the zero-copy read of `count` elements at element `offset`
    /// into `buf`, without waiting: its work request id and the
    /// connection generation it was posted under. The caller keeps
    /// `buf` alive and untouched until the request is over.
    fn post_read_registered<T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
        buf: &RegisteredBuffer<T>,
    ) -> io::Result<(u64, u32)> {
        let (byte_offset, byte_len) = self.registered_span::<T>("read", offset, count, buf)?;
        let mr = buf.registered()?;
        let slot = buf.connection.borrow();
        let conn = slot.get()?;
        let wr_id = conn.post_read(&mr, 0, self.remote_addr + byte_offset, self.rkey, byte_len)?;
        Ok((wr_id, slot.generation))
    }

    /// Post the zero-copy write of `buf`'s first `count` elements to
    /// element `offset`, without waiting: as
    /// [`Self::post_read_registered`].
    fn post_write_registered<T: RemoteSafe>(
        &self,
        offset: u64,
        count: usize,
        buf: &RegisteredBuffer<T>,
    ) -> io::Result<(u64, u32)> {
        let (byte_offset, byte_len) = self.registered_span::<T>("write", offset, count, buf)?;
        let mr = buf.registered()?;
        let slot = buf.connection.borrow();
        let conn = slot.get()?;
        let remote = self.remote_addr + byte_offset;
        // Inline saves the device one trip to the buffer's memory.
        let wr_id = if byte_len <= conn.inline_cap() {
            conn.post_write_inline(buf.buf.as_ptr() as u64, remote, self.rkey, byte_len)?
        } else {
            conn.post_write(&mr, 0, remote, self.rkey, byte_len)?
        };
        Ok((wr_id, slot.generation))
    }

    /// Post a staged read of `len` bytes at `remote_addr` through the
    /// region's connection, to be turned into its value by `finish`.
    fn submit_staged_read<'a, R>(
        &self,
        remote_addr: u64,
        len: usize,
        finish: Box<dyn FnOnce(&[u8]) -> R + 'a>,
    ) -> io::Result<Pending<'a, R>> {
        let mut slot = self.connection.borrow_mut();
        let (wr_id, staged) = slot.submit_staged_read(len, remote_addr, self.rkey)?;
        let generation = slot.generation;
        drop(slot);
        Ok(Pending::new(
            Rc::clone(&self.connection),
            wr_id,
            generation,
            Some(staged),
            finish,
        ))
    }

    /// Post a staged (or inline) write of the `len` bytes at `src` to
    /// `remote_addr` through the region's connection. The caller
    /// guarantees `len` readable bytes at `src` for the call.
    fn submit_staged_write(
        &self,
        src: *const u8,
        len: usize,
        remote_addr: u64,
    ) -> io::Result<Pending<'static, ()>> {
        let mut slot = self.connection.borrow_mut();
        let (wr_id, staged) = slot.submit_staged_write(src, len, remote_addr, self.rkey)?;
        let generation = slot.generation;
        drop(slot);
        Ok(Pending::new(
            Rc::clone(&self.connection),
            wr_id,
            generation,
            staged,
            Box::new(|_: &[u8]| ()),
        ))
    }

    /// The checks the registered-buffer operations share: the buffer
    /// belongs to the region's group, `count` fits it, and the span
    /// of `offset`..`offset + count` elements of `T` is the region's
    /// to access — returned as its byte offset and length.
    fn registered_span<T: RemoteSafe>(
        &self,
        op: &str,
        offset: u64,
        count: usize,
        buf: &RegisteredBuffer<T>,
    ) -> io::Result<(u64, usize)> {
        if buf.group != self.group {
            return Err(invalid(format!(
                "the buffer is registered for group {}, not the region's group {}",
                buf.group, self.group
            )));
        }
        if count > buf.buf.len() {
            return Err(invalid(format!(
                "{op} of {count} elements exceeds the registered buffer of {} elements",
                buf.buf.len()
            )));
        }
        self.typed_span::<T>(op, offset, count)
    }

    /// The byte offset and length of the span of `count` elements of
    /// `T` starting at element `offset`, after the checks every typed
    /// operation of the region makes: `T` matches the registered
    /// layout, the span lies within the region, and its start is
    /// aligned for `T`. `op` names the operation in error messages.
    fn typed_span<T: RemoteSafe>(
        &self,
        op: &str,
        offset: u64,
        count: usize,
    ) -> io::Result<(u64, usize)> {
        self.check_elem::<T>()?;
        let elem = size_of::<T>();
        let byte_offset = offset.saturating_mul(elem as u64);
        let Some(byte_len) = count.checked_mul(elem) else {
            return Err(invalid(format!(
                "{op} of {count} elements of {elem} bytes overflows the length"
            )));
        };
        if byte_offset.saturating_add(byte_len as u64) > self.size as u64 {
            return Err(invalid(format!(
                "{op} of {count} elements at element offset {offset} exceeds the region of {} elements of {elem} bytes",
                self.size / elem
            )));
        }
        if !(self.remote_addr + byte_offset).is_multiple_of(align_of::<T>() as u64) {
            return Err(invalid(format!(
                "{op} at element offset {offset} is misaligned for elements of alignment {}",
                align_of::<T>()
            )));
        }
        Ok((byte_offset, byte_len))
    }

    /// Reject a `T` whose layout is not the layout the region is
    /// shared as.
    fn check_elem<T: RemoteSafe>(&self) -> io::Result<()> {
        if size_of::<T>() as u32 == self.elem_size && align_of::<T>() as u32 == self.elem_align {
            return Ok(());
        }
        Err(invalid(format!(
            "the region is shared as elements of {} (size {}, alignment {}), not {} (size {}, alignment {})",
            self.elem_type,
            self.elem_size,
            self.elem_align,
            type_name::<T>(),
            size_of::<T>(),
            align_of::<T>()
        )))
    }
}

/// A buffer registered once for the RDMA connection of one group: the
/// zero-copy data path.
///
/// Created by [`RemoteMemorySession::register_buffer`] or
/// [`RemoteMemorySession::register_buffer_typed`] after the group's
/// session has run, and read and written through a
/// [`RemoteMemoryRegion`] of the same group with
/// [`RemoteMemoryRegion::read_into_registered`] and
/// [`RemoteMemoryRegion::write_from_registered`]: the device moves
/// data straight between the region and this buffer — no per-call
/// registration, no staging copy.
///
/// The buffer never moves or reallocates: the registration pins its
/// address. If the group's connection is replaced — a fresh session
/// after the old one failed, run by
/// [`RemoteMemorySession::join_and_fetch`] — the registration is remade in
/// the new connection's protection domain on the next use. `T`
/// follows the library's element rules: a [`RemoteSafe`] type,
/// matching the layout the sharing side registered the region as.
pub struct RegisteredBuffer<T = u8> {
    /// The group whose connection the buffer is registered in.
    pub(crate) group: u32,
    /// The group's connection slot, shared with the provider's
    /// session for the group.
    pub(crate) connection: Rc<RefCell<GroupConnection>>,
    /// The group generation the registration was made in; a
    /// connection replacement bumps the group's, which is what makes
    /// the next use re-register.
    pub(crate) generation: Cell<u32>,
    /// The registration, in the group connection's protection
    /// domain; absent until first use.
    pub(crate) mr: RefCell<Option<rdma::MemoryRegion>>,
    /// The buffer.
    pub(crate) buf: Vec<T>,
}

impl<T: RemoteSafe> RegisteredBuffer<T> {
    /// The group the buffer is registered for.
    pub fn group(&self) -> u32 {
        self.group
    }

    /// The buffer's element count.
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Whether the buffer has no elements.
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// The buffer's elements, for reading.
    pub fn as_slice(&self) -> &[T] {
        &self.buf
    }

    /// The buffer's elements, for writing — e.g. filling the buffer
    /// before a [`RemoteMemoryRegion::write_from_registered`]. The
    /// registration pins memory, not contents: mutation is safe.
    pub fn as_mut_slice(&mut self) -> &mut [T] {
        &mut self.buf
    }

    /// The registration in the group connection's current protection
    /// domain, remade if the connection was replaced (or never
    /// established) since the last one. The returned borrow outlives
    /// this call; the group's connection cell is borrowed only
    /// inside.
    fn registered(&self) -> io::Result<Ref<'_, rdma::MemoryRegion>> {
        let slot = self.connection.borrow_mut();
        if self.mr.borrow().is_none() || self.generation.get() != slot.generation {
            // Deregister while the old domain is still alive — the
            // registration itself keeps it alive until this returns —
            // then register the buffer, pinned at its address, in the
            // current connection's domain.
            *self.mr.borrow_mut() = None;
            let conn = slot.get()?;
            let len = self.buf.len() * size_of::<T>();
            let mr = conn.register_addr(self.buf.as_ptr() as u64, len)?;
            *self.mr.borrow_mut() = Some(mr);
            self.generation.set(slot.generation);
        }
        drop(slot);
        Ok(Ref::map(self.mr.borrow(), |mr| {
            mr.as_ref().expect("the registration was just made")
        }))
    }
}

impl<T> fmt::Debug for RegisteredBuffer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegisteredBuffer")
            .field("group", &self.group)
            .field("len", &self.buf.len())
            .field("generation", &self.generation)
            .field("registered", &self.mr.borrow().is_some())
            .finish()
    }
}

impl RemoteMemorySession {
    /// Prepare a provider for the remote machine described by `addr`.
    ///
    /// Nothing connects here: the first [`Self::join_and_fetch`] runs a
    /// session — the metadata exchange and the group's RDMA
    /// connection. Group connections get staging pools of 1 MiB;
    /// tune that with [`Self::with_staging_capacity`].
    pub fn new(addr: RemoteMemoryProviderAddr) -> Self {
        Self {
            addr,
            channels: RefCell::new(HashMap::new()),
            connections: RefCell::new(HashMap::new()),
            regions: RefCell::new(HashMap::new()),
            staging_capacity: Cell::new(DEFAULT_STAGING_CAPACITY),
        }
    }

    /// Builder-style: set the staging-pool capacity of the group
    /// connections, in bytes (1 MiB by default).
    ///
    /// A group's pool is created lazily by the first read or write
    /// through the group, at the capacity current then; operations
    /// larger than the pool are chunked through it in pool-sized
    /// pieces, so the capacity trades memory for fewer chunks on
    /// large operations. See also [`Self::set_staging_capacity`],
    /// which also affects pools that already exist.
    pub fn with_staging_capacity(self, bytes: usize) -> Self {
        self.staging_capacity.set(clamp_staging_capacity(bytes));
        self
    }

    /// The staging-pool capacity of the group connections, in bytes.
    pub fn staging_capacity(&self) -> usize {
        self.staging_capacity.get()
    }

    /// Change the staging-pool capacity, in bytes, for every group.
    ///
    /// Existing pools are dropped — deregistered — and re-created
    /// lazily by the next operation through them, at the new size; a
    /// pool that pending submitted operations still own spans of is
    /// kept until the first operation that finds it idle, so the
    /// device never loses memory it is using. Groups that have not
    /// run a session yet pick the capacity up when they do.
    pub fn set_staging_capacity(&self, bytes: usize) {
        let capacity = clamp_staging_capacity(bytes);
        self.staging_capacity.set(capacity);
        for connection in self.connections.borrow().values() {
            let mut slot = connection.borrow_mut();
            slot.capacity = capacity;
            if slot.staging.as_ref().is_some_and(|stage| stage.alloc.is_idle()) {
                slot.staging = None;
            }
        }
    }

    /// The group's connection slot, shared with the region handles
    /// handed out for the group: absent until the group's first
    /// [`Self::join_and_fetch`] creates it.
    fn connection_slot(&self, group: u32) -> Option<Rc<RefCell<GroupConnection>>> {
        self.connections.borrow().get(&group).cloned()
    }

    /// The inline budget the device granted the group's RDMA
    /// connection, in bytes.
    ///
    /// Writes of at most this many bytes travel inline, straight out
    /// of the caller's memory; larger ones copy through the group
    /// connection's staging pool (see [`RemoteMemoryRegion::write`]).
    /// The budget is granted when the group's session runs its
    /// rendezvous, so a group that has not joined yet has none to
    /// report.
    pub fn inline_cap(&self, group: u32) -> io::Result<usize> {
        let connection = self.connection_slot(group).ok_or_else(no_session)?;
        let slot = connection.borrow();
        let conn = slot.get()?;
        Ok(conn.inline_cap())
    }

    /// Register `buffer` for the connection of `group`, once: the
    /// zero-copy data path.
    ///
    /// The returned [`RegisteredBuffer`] is read and written through
    /// the group's regions with
    /// [`RemoteMemoryRegion::read_into_registered`] and
    /// [`RemoteMemoryRegion::write_from_registered`] — the device
    /// moves data straight between the region and the buffer, with no
    /// per-call registration and no staging copy. The group's session
    /// must have run — a successful [`Self::join_and_fetch`]: the
    /// registration is made in the group connection's protection
    /// domain, which the session's rendezvous creates. An empty
    /// buffer cannot be registered. For a buffer of another element
    /// type, see [`Self::register_buffer_typed`].
    pub fn register_buffer(&self, group: u32, buffer: Vec<u8>) -> io::Result<RegisteredBuffer> {
        self.register_buffer_typed(group, buffer)
    }

    /// Register a `Vec` of `T`s for the connection of `group`, once:
    /// as [`Self::register_buffer`], for the typed element rules —
    /// `T` must be the element type the region is shared as, as
    /// everywhere in the library.
    pub fn register_buffer_typed<T: RemoteSafe>(
        &self,
        group: u32,
        buffer: Vec<T>,
    ) -> io::Result<RegisteredBuffer<T>> {
        if buffer.is_empty() {
            return Err(invalid("cannot register an empty buffer"));
        }
        let connection = self.connection_slot(group).ok_or_else(no_session)?;
        let slot = connection.borrow_mut();
        let conn = slot.get()?;
        let len = buffer.len() * size_of::<T>();
        let mr = conn.register_addr(buffer.as_ptr() as u64, len)?;
        let generation = slot.generation;
        drop(slot);
        Ok(RegisteredBuffer {
            group,
            connection,
            generation: Cell::new(generation),
            mr: RefCell::new(Some(mr)),
            buf: buffer,
        })
    }

    /// The region catalogued under `name`, with its binding for
    /// `group` — the region the provider serves to that group.
    ///
    /// Joins nothing: the group's session — a successful
    /// [`Self::join_and_fetch`] — must have run first, or the lookup
    /// fails ([`GetRegionError::Unavailable`]); a name the remote
    /// never registered fails as [`GetRegionError::NotFound`]. Names
    /// are unique on the remote — registering under a taken name
    /// replaces the region — and the cache is as fresh as the last
    /// join_and_fetch of the group.
    pub fn find_remote_by_name(
        &self,
        name: &str,
        group: u32,
    ) -> Result<RemoteMemoryRegion, GetRegionError> {
        let regions = self.regions.borrow();
        let entry = regions
            .get(name)
            .ok_or_else(|| GetRegionError::NotFound(RegionNotFound { name: name.to_owned() }))?;
        let tuple = entry
            .groups
            .get(&group)
            .ok_or_else(|| GetRegionError::Unavailable {
                name: name.to_owned(),
                group,
            })?;
        // The group's connection slot: the session's when one exists,
        // a fresh empty one otherwise (reads through it fail: a
        // join_and_fetch of the group is needed first).
        let connection = self
            .connection_slot(group)
            .unwrap_or_else(|| Rc::new(RefCell::new(GroupConnection::empty())));
        Ok(RemoteMemoryRegion {
            connection,
            remote_addr: tuple.remote_addr,
            size: tuple.size,
            rkey: tuple.rkey,
            group,
            elem_size: entry.elem_size,
            elem_align: entry.elem_align,
            elem_type: entry.elem_type.clone(),
        })
    }

    /// Join `group` and fetch the region metadata from the remote
    /// machine, for the tuples of `group`.
    ///
    /// Runs (or reuses) the group's session over the metadata channel:
    /// a fresh session greets the remote, joins the group, and
    /// connects over RDMA — the remote accepts that connection into
    /// the group's protection domain — then receives the region
    /// catalog and the group's tuples, which fill the region cache
    /// [`Self::find_remote_by_name`] hands out regions from. A
    /// repeated call re-requests
    /// both over the open channel, picking up regions the remote
    /// registered since; if that exchange fails, the channel is
    /// dropped and the next call runs a fresh session. (The rkeys a
    /// re-request picks up are the *current* ones — the fresh rkey of
    /// a re-granted windowed region travels this path.)
    ///
    /// A fresh session replaces the group's RDMA connection: the
    /// connection's staging pool is dropped with it, and registered
    /// buffers re-register into the new connection's protection
    /// domain on their next use. [`Self::reconnect`] drops the open
    /// channel and runs this fresh-session path — the recovery for a
    /// group whose connection has failed, which a healthy channel
    /// would otherwise never replace.
    pub fn join_and_fetch(&self, group: u32) -> io::Result<()> {
        // The group's connection slot, created on its first
        // join_and_fetch and shared with the group's region handles.
        let connection = Rc::clone(
            self.connections
                .borrow_mut()
                .entry(group)
                .or_insert_with(|| {
                    Rc::new(RefCell::new(GroupConnection::with_capacity(
                        self.staging_capacity.get(),
                    )))
                }),
        );

        // Re-request over the group's open channel, if it has one.
        // The channel is taken out for the exchange and put back only
        // on success: a failed exchange — the remote went away or the
        // exchange broke — leaves the group with no channel, which is
        // what makes the next join_and_fetch open a fresh session.
        let channel = self.channels.borrow_mut().remove(&group);
        if let Some(mut channel) = channel {
            let exchange = refresh(&mut channel)?;
            self.channels.borrow_mut().insert(group, channel);
            return self.ingest(group, exchange);
        }

        let mut channel = Channel::connect((self.addr.address.as_str(), self.addr.tcp_port))?;
        channel.send(&Message::Hello {
            version: PROTOCOL_VERSION,
        })?;
        match channel.receive()? {
            Message::Welcome { version } if version == PROTOCOL_VERSION => {}
            Message::Welcome { version } => {
                return Err(io::Error::other(format!(
                    "the remote speaks protocol version {version}, not {PROTOCOL_VERSION}"
                )));
            }
            other => {
                return Err(io::Error::other(format!(
                    "expected a greeting reply, got {other:?}"
                )));
            }
        }
        channel.send(&Message::WantGroup { group })?;

        // The rendezvous: the remote, having read the group join,
        // is accepting into the group's protection domain — this
        // connection, which the group's regions read through. The
        // group announced in the connect's private data is what
        // the remote matches its accept against.
        let conn = rdma::Connection::connect_group(
            (self.addr.address.as_str(), self.addr.rdma_port),
            group,
        )?;
        {
            let mut slot = connection.borrow_mut();
            // The new connection has a protection domain of its
            // own: drop the staging pool — its registration
            // belongs to the old domain — while the old
            // connection is still alive to own that domain, then
            // swap in the new connection and bump the generation,
            // which is what makes registered buffers re-register
            // on their next use.
            slot.staging = None;
            slot.abandoned.clear();
            slot.parked.clear();
            slot.connection = Some(conn);
            slot.capacity = self.staging_capacity.get();
            slot.generation = slot.generation.wrapping_add(1);
        }

        // The exchange completes the session: the channel enters the
        // map — kept open for re-requests — once it has served one.
        let exchange = receive_exchange(&mut channel)?;
        self.channels.borrow_mut().insert(group, channel);
        self.ingest(group, exchange)
    }

    /// Forget `group`'s open channel and run a fresh session to
    /// completion: the recovery for a failed connection, in one
    /// call.
    ///
    /// A fresh session is a new metadata exchange *and* a new RDMA
    /// connection: the group's connection is replaced (the staging
    /// pool is dropped with it and registered buffers re-register on
    /// their next use, as in any connection replacement), and the
    /// remote accepts into the group's protection domain, so the
    /// group's tuples keep working over the new connection. With the
    /// session run here, its tuples re-request is done by the time
    /// this returns — the fresh rkey of a re-granted revocable
    /// region is already in the cache, one lookup away.
    ///
    /// The recovery path for a group whose connection has *failed*
    /// rather than merely gone stale: a queue pair error leaves the
    /// connection unusable, while a healthy metadata channel would
    /// make [`Self::join_and_fetch`] merely refresh the tuples over it —
    /// never touching the connection. Dropping the channel forces
    /// the fresh session that replaces the connection, and running
    /// it here makes this call the whole recovery, complete when it
    /// returns. A group that never joined gets a first session; a
    /// failed attempt leaves the channel dropped, so the retry is
    /// this call again.
    pub fn reconnect(&self, group: u32) -> io::Result<()> {
        // Forget the group's open channel: no entry means the fresh
        // session join_and_fetch then runs.
        self.channels.borrow_mut().remove(&group);
        self.join_and_fetch(group)
    }

    /// Fill the cache from the exchange of `group`'s session.
    ///
    /// `pub(crate)` for the inner tests: the replacement and rotation
    /// rules live here, and they are testable without hardware.
    pub(crate) fn ingest(&self, group: u32, exchange: (Message, Message)) -> io::Result<()> {
        let (
            Message::Metadata { regions },
            Message::Tuples {
                group: served,
                tuples,
            },
        ) = exchange
        else {
            return Err(io::Error::other(
                "the remote replied with something other than the catalog and the tuples",
            ));
        };
        if served != group {
            return Err(io::Error::other(format!(
                "the remote served group {served}, not {group}"
            )));
        }

        let tuples_by_id: HashMap<u32, TupleDesc> = tuples
            .iter()
            .copied()
            .map(|tuple| (tuple.region_id, tuple))
            .collect();
        let mut active = self.regions.borrow_mut();
        // The catalog is complete: names gone from it are gone from
        // the cache.
        let live: HashSet<&str> = regions.iter().map(|region| region.name.as_str()).collect();
        active.retain(|name, _| live.contains(name.as_str()));
        for region in &regions {
            // A fresh id under a known name is a re-registration
            // (the remote replaces a region registered under a taken
            // name): the old registration's bindings are dead, so
            // the entry resets with it.
            let entry = active
                .entry(region.name.clone())
                .or_insert_with(|| RegionEntry::from_desc(region));
            if entry.id != region.id {
                *entry = RegionEntry::from_desc(region);
            }
            // The group's binding is the exchange's fresh tuple — a
            // re-request's rotated rkey travels this path — or
            // nothing, if the exchange served none.
            entry.groups.remove(&group);
            if let Some(tuple) = tuples_by_id.get(&region.id) {
                entry.groups.insert(
                    group,
                    GroupTuple {
                        remote_addr: tuple.remote_addr,
                        size: tuple.size as usize,
                        rkey: tuple.rkey,
                    },
                );
            }
        }
        Ok(())
    }
}

/// Receive the two-message reply of an exchange: the catalog, then
/// the tuples. A `ServeError` reply — the remote cannot serve this
/// exchange — becomes the session's error, carrying the remote's own
/// reason with it.
fn receive_exchange(channel: &mut Channel) -> io::Result<(Message, Message)> {
    let catalog = served(channel.receive()?)?;
    let tuples = served(channel.receive()?)?;
    Ok((catalog, tuples))
}

/// A reply that is not the remote's refusal to serve; the refusal
/// becomes the error, with the remote's reason.
fn served(message: Message) -> io::Result<Message> {
    match message {
        Message::ServeError { message } => Err(io::Error::other(format!(
            "the remote cannot serve this exchange: {message}"
        ))),
        exchange => Ok(exchange),
    }
}

/// Re-request the catalog and the tuples over an open session.
fn refresh(channel: &mut Channel) -> io::Result<(Message, Message)> {
    channel.send(&Message::Update)?;
    receive_exchange(channel)
}
