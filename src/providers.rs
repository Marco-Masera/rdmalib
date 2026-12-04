//! Server side: memory regions shared with remote machines.
//!
//! [`SharedMemoryProvider`] owns the registered regions, assigning
//! each a fresh id and handing out a [`SharedMemoryRegionHandle`] for
//! continued access. Regions are shared as bytes ([`Self::register`])
//! or as a `Vec` of any [`crate::RemoteSafe`] type
//! ([`Self::register_typed`]) — either way without copying: the buffer
//! is moved in, and only its address and size travel further. Readers
//! are accepted into groups that share a protection domain.
//! [`Self::serve`] starts the metadata service: a background thread
//! accepting readers over TCP, each joining a group of the reader's
//! choice and connecting over RDMA into the group's protection
//! domain, then receiving the region catalog and the group's tuples.

use std::any::{Any, type_name};
use std::cell::{Cell, Ref, RefCell, RefMut};
use std::collections::HashMap;
use std::io;
use std::marker::PhantomData;
use std::mem::{align_of, size_of};
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream};
use std::os::unix::io::AsRawFd;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::RemoteSafe;
use crate::meta::{Channel, Message, PROTOCOL_VERSION, RegionDesc, TupleDesc};
use crate::rdma;
use crate::rdma::is_flushed;

/// A memory region to be shared with remote machines, as raw bytes.
///
/// Owns the region's buffer. Registering the metadata with a
/// [`SharedMemoryProvider`] moves the buffer into the provider; a
/// handle is returned for continued access. For a `Vec` of some other
/// [`RemoteSafe`] element type, use
/// [`SharedMemoryProvider::register_typed`]. Deliberately not
/// `Clone`: cloning would duplicate the region's memory.
#[derive(Debug)]
pub struct SharedMemoryRegionMetadata {
    /// Name of the region. Names need not be unique - an ID will be set upon registering
    pub name: String,
    /// The region's buffer.
    pub buffer: Vec<u8>,
}

impl SharedMemoryRegionMetadata {
    /// Create region metadata from a name and its buffer.
    pub fn new(name: impl Into<String>, buffer: Vec<u8>) -> Self {
        Self {
            name: name.into(),
            buffer,
        }
    }
}

/// Connection parameters of this node's memory provider service.
///
/// Built by the node sharing memory and handed to
/// [`SharedMemoryProvider::new`]:
/// [`SharedMemoryProvider::serve`] binds both ports — the TCP
/// port carries the metadata exchange, the RDMA port the memory
/// traffic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SharedMemoryProviderAddr {
    /// RDMA port the provider serves memory on.
    pub rdma_port: u16,
    /// Desired TCP port for the metadata exchange.
    pub tcp_port: u16,
}

impl SharedMemoryProviderAddr {
    /// Describe this provider's RDMA and TCP ports.
    pub fn new(rdma_port: u16, tcp_port: u16) -> Self {
        Self {
            rdma_port,
            tcp_port,
        }
    }
}

/// A registered region's buffer, type-erased: the `Vec<u8>` or
/// `Vec<T>` moved in at registration, kept alive and dropped
/// correctly until the provider goes away. Never read directly —
/// borrows go through the `Rc` clone the handle holds.
type Owner = Rc<RefCell<Box<dyn Any>>>;

/// Serves the memory regions shared with remote machines.
///
/// Constructed from a [`SharedMemoryProviderAddr`]. Regions are
/// registered with [`Self::register`] (a `Vec<u8>`) or
/// [`Self::register_typed`] (a `Vec` of any [`RemoteSafe`] type):
/// each takes ownership of the buffer without copying it and assigns
/// the region an id. [`Self::serve`] starts the metadata service on a
/// background thread; a reader's session there greets over TCP,
/// joins the group of the reader's choosing, and connects over RDMA —
/// accepted into the group's protection domain, created with the
/// group's first reader, so every reader of the group shares the
/// rkey of each tuple. (remote_addr, size, rkey) tuples are created
/// lazily by [`Self::get_shared_mr`], one per (region, group) pair,
/// and served with the catalog; readers re-request them over their
/// open session at any time.
///
/// A region's grant to a group is a plain registration — forever,
/// for the provider's lifetime — unless the region is registered
/// `revocable` ([`Self::register_typed`]): then each group's tuple
/// carries a memory window's rkey instead, which
/// [`Self::revoke_region`]/[`Self::grant_region`] can kill or re-grant
/// with a completion-linearized bind.
#[derive(Debug)]
pub struct SharedMemoryProvider {
    addr: SharedMemoryProviderAddr,
    /// The state shared with the service thread: everything the
    /// metadata channel serves, and everything it needs to serve it.
    pub(crate) shared: Shared,
    /// The registered regions' buffers by id, shared with the handles
    /// and confined to the application thread (`Rc`): the service
    /// works from the address and size captured in the catalog and
    /// never touches a buffer.
    owners: RefCell<HashMap<u32, Owner>>,
    /// The running service, after [`Self::serve`].
    service: RefCell<Option<ServiceThread>>,
    next_id: Cell<u32>,
}

/// Handle to a region registered with a [`SharedMemoryProvider`].
///
/// Grants read and write access to the region's buffer via [`Self::borrow`]
/// and [`Self::borrow_mut`] — as `T`s for a region registered with
/// [`SharedMemoryProvider::register_typed`], as bytes for one
/// registered with [`SharedMemoryProvider::register`] (then `T`
/// is `u8`). The usual `RefCell` rule applies: only one borrow of a
/// given buffer can be active at a time. The provider keeps working
/// while a buffer is borrowed; it co-owns the buffer and keeps it
/// alive (and registered) for as long as it lives, so the handle
/// grants access, not ownership.
#[derive(Debug)]
pub struct SharedMemoryRegionHandle<T = u8> {
    id: u32,
    /// Shared with the provider's region entry; keeps the buffer alive.
    owner: Owner,
    /// The element type the buffer is viewed as. The handle never
    /// owns a `T`; `fn() -> T` keeps it covariant in `T`.
    _view: PhantomData<fn() -> T>,
}

/// A region's entry in the catalog the metadata channel serves: what
/// the readers see, plus the byte address and size tuple creation
/// works from. Plain data, deliberately without the buffer itself:
/// tuples are created from the address captured at registration, so
/// the service never touches a buffer the application may be
/// borrowing.
#[derive(Debug, Clone)]
struct RegionInfo {
    name: String,
    /// The region's buffer address, in bytes, captured at
    /// registration.
    remote_addr: u64,
    /// The region's buffer size, in bytes.
    size: usize,
    /// `size_of` of the element type the region is shared as.
    elem_size: u32,
    /// `align_of` of the element type the region is shared as.
    elem_align: u32,
    /// `std::any::type_name` of the element type, for diagnostics.
    elem_type: String,
    /// Whether the region is served to each group through a
    /// revocable memory window — the `revocable` flag of
    /// [`SharedMemoryProvider::register_typed`] — instead of a
    /// plain registration. Captured at registration and never
    /// revisited: a region is born revocable or never.
    windowed: bool,
}

/// Internal bookkeeping for one group of readers: they share the
/// group's protection domain, and the group's access *bindings* —
/// what the tuples served to its readers carry, and what revocation
/// reaches — live with the domain and the connections. Keeping them
/// under the groups lock together is what lets a window operation
/// (a bind posted through one of the connections, its completion
/// awaited — see [`Shared::bind_through`]) hold exactly one lock:
/// the queue pair, the window, and the registration are all there.
#[derive(Debug)]
struct GroupEntry {
    /// The group's protection domain, created with the group's first
    /// accepted connection; the queue pairs of all the group's
    /// connections live in it.
    pd: rdma::ProtectionDomain,
    /// The group's accepted reader connections.
    connections: Vec<rdma::Connection>,
    /// The group's bindings by region id: how each region it can see
    /// is accessed — a plain registration, or, for a region
    /// registered revocable, a window binding. Created lazily by the
    /// group's tuple requests, kept alive until the provider is
    /// dropped.
    bindings: HashMap<u32, GroupBinding>,
    /// Window operations owed to the group, by region id: requested
    /// while the group had no live connection to post them through.
    /// The latest request per region wins. The group's next
    /// connection applies them, in the handshake, before its tuples
    /// are served (see [`Shared::window_operation`]).
    owed: HashMap<u32, WindowOperation>,
}

/// The provider state shared with the service and session threads:
/// the catalog they serve and the groups they accept readers into.
/// Each group carries its own bindings (see [`GroupEntry`]), so no
/// path nests locks: the catalog is consulted first and released,
/// then everything group-scoped — tuple creation, window operations —
/// happens under the groups lock alone.
///
/// `pub(crate)` (with the provider's `shared` field and
/// [`Shared::catalog_and_tuples`]) so the inner tests can observe
/// what an exchange serves without hardware.
#[derive(Debug, Clone)]
pub(crate) struct Shared {
    /// The region catalog by id.
    catalog: Arc<Mutex<HashMap<u32, RegionInfo>>>,
    /// Reader groups by group id.
    groups: Arc<Mutex<HashMap<u32, GroupEntry>>>,
}

/// How one group accesses one region: the grant its served tuple
/// carries, and what revoking can reach.
#[derive(Debug)]
enum GroupBinding {
    /// A plain registration in the group's protection domain: the
    /// tuple's rkey is the registration's, granted for the
    /// provider's lifetime.
    Registration(rdma::MemoryRegion),
    /// A type 1 memory window bound over the region's memory: the
    /// tuple's rkey is the window's — revocable by binding the
    /// window to zero length (its rkey then fails every access with
    /// a remote access violation, the classifiable way), re-grantable
    /// by binding the full range again, each bind rotating to a
    /// fresh rkey that never revives a previous one.
    Window {
        window: rdma::MemoryWindow,
        /// The registration the window binds over. It only pins the
        /// memory and scopes the range — its own rkey is never
        /// served, and its access flags are moot: the binding's
        /// flags are the window's.
        backing: rdma::MemoryRegion,
    },
}

impl GroupBinding {
    /// The tuple served for the (region, group): the memory's
    /// (remote_addr, size, rkey).
    fn tuple(&self) -> (u64, usize, u32) {
        match self {
            GroupBinding::Registration(mr) => mr.tuple(),
            GroupBinding::Window { window, backing } => {
                (backing.addr(), backing.size(), window.rkey())
            }
        }
    }

    /// Whether the binding is a window one — the only kind
    /// [`SharedMemoryProvider::revoke_region`] can act on.
    fn window(&self) -> Option<(&rdma::MemoryWindow, &rdma::MemoryRegion)> {
        match self {
            GroupBinding::Registration(_) => None,
            GroupBinding::Window { window, backing } => Some((window, backing)),
        }
    }
}

impl SharedMemoryProvider {
    /// Create a provider serving memory over `addr`'s RDMA port and
    /// exchanging metadata over its TCP port, once [`Self::serve`] is
    /// called.
    pub fn new(addr: SharedMemoryProviderAddr) -> Self {
        Self {
            addr,
            shared: Shared {
                catalog: Arc::new(Mutex::new(HashMap::new())),
                groups: Arc::new(Mutex::new(HashMap::new())),
            },
            owners: RefCell::new(HashMap::new()),
            service: RefCell::new(None),
            next_id: Cell::new(0),
        }
    }

    /// Bind the provider's ports and serve readers in the background.
    ///
    /// The metadata listener binds the TCP port on every IPv4
    /// interface; the RDMA listener binds the RDMA port with a
    /// wildcard address, across the node's RDMA devices. Both stay
    /// bound until the provider is dropped. A reader's session: it
    /// greets over TCP, joins the group of its choosing, and connects
    /// over RDMA, which the service accepts into that group's
    /// protection domain — the group, and its domain, are created by
    /// the group's first reader. The reader then receives the region
    /// catalog and the group's tuples, and may re-request them over
    /// its open session at any time. Regions registered before or
    /// after this call are served alike.
    ///
    /// The service runs one rendezvous at a time; each open session
    /// then waits for its reader's requests on a thread of its own,
    /// so one connected reader never blocks another's join. The
    /// accept loop waits on the listener itself, so a connection is
    /// taken the moment it arrives — a recovering reader's fresh
    /// session is never delayed by the shutdown-check interval. A
    /// rendezvous whose reader never connects its RDMA side (or
    /// whose connection churn arrives instead — see
    /// [`rdma::Listener::accept_group_into`]) fails within the
    /// accept's bound rather than stalling the rendezvous of the
    /// readers behind it: its reader retries the exchange, and the
    /// service moves on.
    pub fn serve(&self) -> io::Result<()> {
        if self.service.borrow().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the provider is already serving",
            ));
        }
        let tcp = TcpListener::bind((Ipv4Addr::UNSPECIFIED, self.addr.tcp_port))?;
        let rdma_listener = rdma::Listener::bind(SocketAddrV4::new(
            Ipv4Addr::UNSPECIFIED,
            self.addr.rdma_port,
        ))?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let service = Service {
            shutdown: Arc::clone(&shutdown),
            tcp,
            rdma: rdma_listener,
            shared: self.shared.clone(),
            sessions: Vec::new(),
        };
        let handle = thread::spawn(move || service.run());
        *self.service.borrow_mut() = Some(ServiceThread { handle, shutdown });
        Ok(())
    }

    /// Take ownership of `metadata` and assign the region a fresh id.
    ///
    /// The byte-flavored entry point; the `revocable` flag and all
    /// other semantics are those of [`Self::register_typed`], the one
    /// implementation. Returns a handle for continued access to the
    /// buffer; the assigned id is available as
    /// [`SharedMemoryRegionHandle::id`]. No tuples are created here:
    /// they materialize when a reader's session is served, one per
    /// (region, group) pair.
    pub fn register(
        &self,
        metadata: SharedMemoryRegionMetadata,
        revocable: bool,
    ) -> SharedMemoryRegionHandle {
        self.register_typed(metadata.name, metadata.buffer, revocable)
    }

    /// Take ownership of a `Vec` of `T`s and assign the region a fresh
    /// id, sharing it without copying: the buffer's heap allocation
    /// does not move with the value, and remote readers access it in
    /// place.
    ///
    /// `T` must be the type the readers read the region as: its size
    /// and alignment travel with the region's metadata, so the reader
    /// side rejects a `T` that does not match them — but type identity
    /// across separately compiled applications cannot be verified, so
    /// a same-sized, same-aligned `T` still reads whatever bytes the
    /// sharing side meant by its type. Returns a handle granting
    /// access to the buffer as a `&[T]`; tuples materialize lazily as
    /// for [`Self::register`], from the byte address and size captured
    /// here, so the buffer is never touched by tuple creation.
    ///
    /// A name identifies at most one live region: registering under
    /// a name the catalog already carries registers a fresher
    /// version of it — the new region replaces the old, which stops
    /// being served (its id becomes unknown to tuple lookups and the
    /// next exchange no longer lists it). The old registration's
    /// bindings and buffer stay alive for the provider's lifetime,
    /// as every registered region's do: there is no unregister.
    ///
    /// With `revocable`, the region's grant to each group is a
    /// **memory window** instead of a plain registration: the tuple a
    /// session serves for it carries its group's window rkey —
    /// revocable with [`Self::revoke_region`] (a zero-length bind,
    /// complete when it returns) and re-grantable with
    /// [`Self::grant_region`] (a fresh rkey the group picks up by
    /// re-requesting its tuples). Without it the grant is a plain
    /// registration, live for the provider's lifetime. The flag is
    /// fixed here, at registration — a region is born revocable or
    /// never, so no session can materialize a plain grant first:
    /// which regions are revocable is the application's policy, while
    /// the *act* of revoking stays an explicit call, never a side
    /// effect.
    ///
    /// # Panics
    ///
    /// Panics if `T` is zero-sized: such a region has no bytes to
    /// share.
    pub fn register_typed<T: RemoteSafe>(
        &self,
        name: impl Into<String>,
        buffer: Vec<T>,
        revocable: bool,
    ) -> SharedMemoryRegionHandle<T> {
        assert!(
            size_of::<T>() > 0,
            "cannot share a Vec of zero-sized elements"
        );
        let name = name.into();
        let id = self.next_id.get();
        self.next_id.set(id + 1);

        let remote_addr = buffer.as_ptr() as u64;
        let size = buffer.len() * size_of::<T>();
        let owner: Owner = Rc::new(RefCell::new(Box::new(buffer)));

        let handle = SharedMemoryRegionHandle {
            id,
            owner: Rc::clone(&owner),
            _view: PhantomData,
        };
        self.owners.borrow_mut().insert(id, Rc::clone(&owner));
        {
            // The name is the region's identity in the catalog:
            // registering under a taken name replaces the old
            // entry, so at most one region is live per name. The
            // old id stops being served — `tuple_of` finds nothing
            // under it — and its bindings and buffer stay alive for
            // the provider's lifetime (there is no unregister).
            let mut catalog = self.shared.catalog.lock().unwrap();
            catalog.retain(|_, info| info.name != name);
            catalog.insert(
                id,
                RegionInfo {
                    name,
                    remote_addr,
                    size,
                    elem_size: size_of::<T>() as u32,
                    elem_align: align_of::<T>() as u32,
                    elem_type: type_name::<T>().to_owned(),
                    windowed: revocable,
                },
            );
        }
        handle
    }

    /// The (remote_addr, size, rkey) tuple of region `id` for `group`,
    /// created on first request.
    ///
    /// Creating a tuple registers the region's buffer in the group's
    /// protection domain: the rkey is a real one, usable by every
    /// reader of the group, and the registration is kept alive for as
    /// long as the provider is. Repeated requests for the same region
    /// and group return the same tuple; registration errors are
    /// reported as `Err`; unknown region ids or groups return
    /// `Ok(None)`.
    ///
    /// This is the data the metadata service serves over TCP; the
    /// service calls it while serving a reader's session, and it
    /// stays available for inspection. Unknown region ids or groups
    /// return `Ok(None)`; registration errors are reported as `Err`.
    /// The buffer is never touched here: its address and size were
    /// captured at registration time, so the application may hold a
    /// borrow of the buffer while tuples are created and served.
    pub fn get_shared_mr(&self, id: u32, group: u32) -> io::Result<Option<(u64, usize, u32)>> {
        self.shared.tuple_of(id, group)
    }

    /// Revoke `group`'s access to region `id`, and report when the
    /// revocation is *complete*.
    ///
    /// Completing means the group's window over the region has bound
    /// to zero length, and the bind's completion has arrived at this
    /// node's device: from that point no access under the previous
    /// binding is served — a request already in flight fails with a
    /// protection violation, a later one is refused the same way —
    /// and everything this node writes to the region afterwards is
    /// invisible through the group's rkey. That completion is the
    /// confirmation to relay to whoever asked for the revocation.
    ///
    /// The binding dies, not the group: the dead rkey keeps being
    /// served to the group (so its accesses fail classifiably, and
    /// it can ask for a re-grant), and [`Self::grant_region`]
    /// re-enables access under a fresh rkey. A group that never got
    /// a tuple has nothing to revoke — trivially revoked. A region
    /// registered non-revocable cannot be revoked this way (an
    /// error).
    ///
    /// A group with **no live connection** — every queue pair of it
    /// failed, e.g. its reader crashed — cannot have the bind posted,
    /// yet nothing can access the region through it either: the
    /// revocation is then *owed* to the group and reported complete.
    /// The group's next connection (a reconnect, or a restarted
    /// reader) applies it in its handshake, before the session's
    /// tuples are served — so before a correct reader, which issues
    /// no access until its session completed, accesses anything. A
    /// dead reader is never waited for. The latest window operation
    /// requested for (region, group) is the one owed.
    pub fn revoke_region(&self, id: u32, group: u32) -> io::Result<()> {
        self.shared
            .window_operation(id, group, WindowOperation::Revoke)
    }

    /// Re-grant `group` access to region `id`: bind its window over
    /// the full range again, under a fresh rkey.
    ///
    /// The grant takes effect at the bind's completion; the group
    /// picks the new rkey up by re-requesting its tuples (its
    /// session's `Update`). A group whose tuple has not materialized
    /// yet is granted lazily by its next tuple request, so this is
    /// trivially `Ok` for it. As with revoking, a group with no live
    /// connection is *owed* the grant, reported complete: its next
    /// connection applies it in the handshake, before the tuples it
    /// serves — which then carry the fresh rkey.
    pub fn grant_region(&self, id: u32, group: u32) -> io::Result<()> {
        self.shared
            .window_operation(id, group, WindowOperation::Grant)
    }

    /// Whether region `id`'s grants are window bindings — the
    /// `revocable` flag captured at registration, the only place it
    /// is ever set. No binding is created here: the window
    /// materializes when a session first serves the region.
    #[cfg(test)]
    pub(crate) fn region_windowed(&self, id: u32) -> bool {
        self.shared
            .catalog
            .lock()
            .unwrap()
            .get(&id)
            .expect("the region is registered")
            .windowed
    }
}

/// Which way a window operation swings the binding it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WindowOperation {
    /// Bind to zero length: revoke the grant.
    Revoke,
    /// Bind over the full range, fresh rkey: re-grant.
    Grant,
}

impl Drop for SharedMemoryProvider {
    /// Stop the service (and with it the open sessions), then
    /// deregister the tuples while the buffers they pin and the
    /// groups (whose protection domains the registrations belong to)
    /// are still alive. A reader mid-exchange can hold the service
    /// thread for up to one message timeout.
    fn drop(&mut self) {
        if let Some(service) = self.service.borrow_mut().take() {
            service.stop();
        }
        // The bindings — registrations and windows — are dropped
        // while the buffers they pin and the groups (whose
        // protection domains they belong to) are still alive.
        let mut groups = self.shared.groups.lock().unwrap();
        for entry in groups.values_mut() {
            entry.bindings.clear();
        }
    }
}

impl<T> SharedMemoryRegionHandle<T> {
    /// The id the provider assigned to this region.
    pub fn id(&self) -> u32 {
        self.id
    }
}

impl<T: RemoteSafe> SharedMemoryRegionHandle<T> {
    /// Immutably borrow the buffer as a slice of `T`s.
    ///
    /// Values may change under the borrow without notice: remote
    /// readers of the region write to the same memory. The `RefCell`
    /// rule synchronizes local access only, never the device.
    pub fn borrow(&self) -> Ref<'_, [T]> {
        Ref::map(self.owner.borrow(), |owner| {
            owner
                .downcast_ref::<Vec<T>>()
                .expect("the handle's type matches its registration")
                .as_slice()
        })
    }

    /// Mutably borrow the buffer as a slice of `T`s, to read and
    /// modify the region's data.
    pub fn borrow_mut(&self) -> RefMut<'_, [T]> {
        RefMut::map(self.owner.borrow_mut(), |owner| {
            owner
                .downcast_mut::<Vec<T>>()
                .expect("the handle's type matches its registration")
                .as_mut_slice()
        })
    }
}

impl Shared {
    /// The (remote_addr, size, rkey) tuple of region `id` for `group`,
    /// created on first request.
    ///
    /// Creating the binding registers the region's buffer in the
    /// group's protection domain — a plain registration, or, for a
    /// region registered revocable, a type 1 window bound over it —
    /// and the binding is kept alive for as long as the provider is, so
    /// repeated requests return its tuple. The buffer is never
    /// touched: its address and size were captured at registration
    /// time. The catalog is consulted first and released, then
    /// everything happens under the groups lock alone — no lock
    /// nesting anywhere, which is why the bindings live in the
    /// group entry.
    fn tuple_of(&self, id: u32, group: u32) -> io::Result<Option<(u64, usize, u32)>> {
        let Some(info) = self.catalog.lock().unwrap().get(&id).cloned() else {
            return Ok(None);
        };
        let mut groups = self.groups.lock().unwrap();
        let Some(entry) = groups.get_mut(&group) else {
            return Ok(None);
        };
        if let Some(binding) = entry.bindings.get(&id) {
            return Ok(Some(binding.tuple()));
        }

        // The backing registration pins the memory and scopes the
        // range; the access a window grants comes from the binding,
        // not from it — for a plain registration the registration
        // itself is the grant. A windowed region's backing must be
        // registered as a window *target*: a bind demands the
        // MW_BIND permission of its target (see
        // `register_window_target`) and is refused otherwise.
        let binding = if info.windowed {
            let backing = entry
                .pd
                .register_window_target(info.remote_addr, info.size)?;
            let window = entry.pd.alloc_mw()?;
            // The bind posts through a live connection of the group
            // and its completion is awaited inside: the served rkey
            // is the *bound* one, never a still-pending bind's.
            entry.bind_through(|conn| {
                conn.bind_mw(&window, &backing, backing.addr(), backing.size() as u64)
            })?;
            GroupBinding::Window { window, backing }
        } else {
            GroupBinding::Registration(entry.pd.register_addr(info.remote_addr, info.size)?)
        };
        let tuple = binding.tuple();
        entry.bindings.insert(id, binding);
        Ok(Some(tuple))
    }

    /// Run one window operation on the binding of (region, group),
    /// and report when it took effect.
    ///
    /// A group with no binding yet has no access to revoke —
    /// trivially done — and its grant is left to the lazy binding
    /// its next tuple request builds. Everything else happens under
    /// the groups lock: the binding, and the connection its bind
    /// posts through, are all there (see [`GroupEntry`]). The
    /// binding is taken out of the map for the operation — the bind
    /// posts through the group's connections while holding the
    /// window and its backing, two borrows of one entry — and put
    /// back whatever the outcome: a failed bind leaves the binding
    /// (and its command) standing, for the retry.
    fn window_operation(&self, id: u32, group: u32, op: WindowOperation) -> io::Result<()> {
        let mut groups = self.groups.lock().unwrap();
        let Some(entry) = groups.get_mut(&group) else {
            return Ok(());
        };
        match entry.apply(id, op) {
            Err(e) if e.kind() == io::ErrorKind::NotConnected => {
                // No live connection: no access through the group is
                // possible until its next one, which applies this
                // first (`GroupEntry::apply_owed`, in the handshake).
                entry.owed.insert(id, op);
                Ok(())
            }
            result => result,
        }
    }
}

impl GroupBinding {
    /// One window operation — the revoke (a bind to zero length) or
    /// the grant (a bind over the full range) — posted through the
    /// group's connections.
    fn bind(&self, entry: &mut GroupEntry, grant: bool) -> io::Result<()> {
        let Some((window, backing)) = self.window() else {
            return Err(io::Error::other(
                "the region is registered non-revocable; \
                 only revocable regions can be revoked or granted",
            ));
        };
        if grant {
            entry
                .bind_through(|conn| {
                    conn.bind_mw(window, backing, backing.addr(), backing.size() as u64)
                })
                .map(|_| ())
        } else {
            entry.bind_through(|conn| conn.unbind_mw(window, backing))
        }
    }
}

impl GroupEntry {
    /// Run window operation `op` on the group's binding of region
    /// `id`, through one of its connections. A region the group has
    /// no binding of yet has nothing to operate on — trivially done,
    /// as before: its lazy binding (on the next tuple request) is
    /// built granted. A success settles what was owed for the region.
    /// `NotConnected` if the group has no live connection.
    fn apply(&mut self, id: u32, op: WindowOperation) -> io::Result<()> {
        let Some(binding) = self.bindings.remove(&id) else {
            self.owed.remove(&id);
            return Ok(());
        };
        let result = match op {
            WindowOperation::Revoke => binding.bind(self, false),
            WindowOperation::Grant => binding.bind(self, true),
        };
        self.bindings.insert(id, binding);
        if result.is_ok() {
            self.owed.remove(&id);
        }
        result
    }

    /// Apply every window operation owed to the group, through its
    /// connections — called by the handshake right after the new
    /// connection joined, under the same lock hold, so the tuples
    /// served next reflect them. An operation that fails stays owed,
    /// and the error is returned: the session must not be served.
    fn apply_owed(&mut self) -> io::Result<()> {
        let owed: Vec<(u32, WindowOperation)> =
            self.owed.iter().map(|(&id, &op)| (id, op)).collect();
        for (id, op) in owed {
            self.apply(id, op)?;
        }
        Ok(())
    }

    /// Post one window operation through one of the group's
    /// connections, newest first, and return the first success.
    ///
    /// A window bind is a work request on a queue pair of the
    /// window's protection domain, so the group's connections are
    /// the queue pairs to post through; the newest is the live
    /// session's, and an older one that has failed flushes the bind
    /// (reported, the binding stands) — which is what walking to
    /// the next connection retries. A connection whose post
    /// flushed is dead, and is pruned right there: a group whose
    /// reader is recovering holds its failed connection until the
    /// fresh rendezvous replaces it, and without the pruning every
    /// later window operation — the agent's per-tick retries above
    /// all — would pay the failed post first, every time. A group
    /// with no connection at
    /// all cannot post: the error says so. The bind's completion is
    /// awaited inside, a few microseconds, under the caller's lock —
    /// every other user of the lock holds it for memory operations
    /// only, so the contention is bounded, and the hold is what
    /// serializes window operations with group changes, exactly the
    /// ordering revocation wants.
    fn bind_through<T>(
        &mut self,
        op: impl Fn(&rdma::Connection) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut failure = None;
        let mut index = self.connections.len();
        while index > 0 {
            index -= 1;
            match op(&self.connections[index]) {
                Ok(value) => return Ok(value),
                Err(e) => {
                    if is_flushed(&e) {
                        self.connections.remove(index);
                    }
                    failure = Some(e);
                }
            }
        }
        if self.connections.is_empty() {
            // Every connection is gone (or none ever was): reported
            // apart, so a window operation can be owed instead.
            let message = match failure {
                Some(e) => format!(
                    "the group has no live connection to post a window operation through \
                     (the last one failed: {e})"
                ),
                None => "the group has no connection to post a window operation through".into(),
            };
            return Err(io::Error::new(io::ErrorKind::NotConnected, message));
        }
        Err(failure.expect("a connection was tried"))
    }
}

impl Shared {
    /// The catalog and the tuples of `group`, as the two messages of a
    /// session's exchange: every registered region, each with its
    /// tuple for the group, created lazily here. A tuple that fails
    /// to materialize is an error — the caller must report it to the
    /// reader ([`Message::ServeError`]) rather than omit the region,
    /// which would surface later as a causeless "no tuple" after a
    /// session that looked successful.
    pub(crate) fn catalog_and_tuples(&self, group: u32) -> io::Result<(Message, Message)> {
        // A snapshot: the lock is released before tuple creation,
        // which takes the same lock itself.
        let catalog: Vec<(u32, RegionInfo)> = {
            let locked = self.catalog.lock().unwrap();
            locked
                .iter()
                .map(|(&id, info)| (id, info.clone()))
                .collect()
        };

        let mut regions = Vec::with_capacity(catalog.len());
        let mut tuples = Vec::with_capacity(catalog.len());
        for (id, info) in catalog {
            regions.push(RegionDesc {
                id,
                name: info.name,
                size: info.size as u64,
                elem_size: info.elem_size,
                elem_align: info.elem_align,
                elem_type: info.elem_type,
            });
            // `Ok(None)` — the region or the group unknown — is the
            // only legitimate skip; any failure to create a tuple
            // fails the exchange.
            if let Some((remote_addr, size, rkey)) = self.tuple_of(id, group)? {
                tuples.push(TupleDesc {
                    region_id: id,
                    remote_addr,
                    size: size as u64,
                    rkey,
                });
            }
        }
        Ok((
            Message::Metadata { regions },
            Message::Tuples { group, tuples },
        ))
    }
}

/// How often the service thread re-checks shutdown while waiting
/// for the next connection. The wait is on the listener itself —
/// readable the moment a connection arrives — so a rendezvous pays
/// microseconds, never up to this interval; only the shutdown
/// check does.
const SERVICE_POLL: Duration = Duration::from_millis(100);

/// The running service, joined when the provider drops.
#[derive(Debug)]
struct ServiceThread {
    handle: JoinHandle<()>,
    shutdown: Arc<AtomicBool>,
}

impl ServiceThread {
    /// Signal the service to stop and wait for it (and its open
    /// sessions) to end.
    fn stop(self) {
        self.shutdown.store(true, Ordering::Relaxed);
        let _ = self.handle.join();
    }
}

/// The metadata service, started by
/// [`SharedMemoryProvider::serve`] on a thread of its own: it
/// owns both listeners and runs the readers' rendezvous, one at a
/// time.
struct Service {
    /// Signals the service and its sessions to stop; the provider's
    /// drop sets it.
    shutdown: Arc<AtomicBool>,
    /// The metadata listener, on the provider's TCP port.
    tcp: TcpListener,
    /// The RDMA listener, on the provider's RDMA port; every
    /// rendezvous is accepted through it, on this thread only.
    rdma: rdma::Listener,
    /// The provider state the sessions serve.
    shared: Shared,
    /// The update halves of the accepted sessions, on their own
    /// threads.
    sessions: Vec<JoinHandle<()>>,
}

impl Service {
    /// Accept readers until shutdown, one rendezvous at a time.
    fn run(mut self) {
        // Polling accept: closing a listener does not reliably wake a
        // blocked accept on Linux, so the listener is non-blocking and
        // each failed attempt waits on the listener's own descriptor
        // — readable the instant a connection arrives, bounded by
        // SERVICE_POLL for the shutdown flag. A fixed sleep here would
        // price every fresh rendezvous — a recovering reader's
        // session re-establishment above all — up to the sleep's
        // whole interval.
        let _ = self.tcp.set_nonblocking(true);
        while !self.shutdown.load(Ordering::Relaxed) {
            match self.tcp.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = self.handshake(stream);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if let Err(e) = rdma::poll_readable(self.tcp.as_raw_fd(), SERVICE_POLL) {
                        eprintln!("the session service's accept wait failed: {e}; retrying");
                        thread::sleep(SERVICE_POLL);
                    }
                }
                Err(_) => thread::sleep(SERVICE_POLL),
            }
            self.sessions.retain(|handle| !handle.is_finished());
        }
        for session in self.sessions.drain(..) {
            let _ = session.join();
        }
    }

    /// The serial half of one reader's session: greet, join a group,
    /// accept the reader's RDMA connection into the group's domain,
    /// and serve the catalog and the tuples. The channel then moves
    /// to the session's own thread, waiting for the reader's update
    /// requests, so the next reader's rendezvous can start at once.
    fn handshake(&mut self, stream: TcpStream) -> io::Result<()> {
        let mut channel = Channel::new(stream)?;
        match channel.receive()? {
            Message::Hello { version } if version == PROTOCOL_VERSION => {
                channel.send(&Message::Welcome { version })?;
            }
            Message::Hello { version } => {
                return Err(io::Error::other(format!(
                    "the reader speaks protocol version {version}, not {PROTOCOL_VERSION}"
                )));
            }
            other => {
                return Err(io::Error::other(format!(
                    "expected a greeting, got {other:?}"
                )));
            }
        }
        let group = match channel.receive()? {
            Message::WantGroup { group } => group,
            other => {
                return Err(io::Error::other(format!(
                    "expected a group join, got {other:?}"
                )));
            }
        };

        // The rendezvous: the reader's RDMA connection follows its
        // group join; accept it into the group's domain, creating the
        // group (and the domain) on first use. The accept matches the
        // group the connection announces in its private data against
        // this session's — a stale or out-of-order request of a
        // concurrent recovery is rejected, never wired into the wrong
        // group's domain. The domain handle is
        // cloned before the blocking accept, so no lock is held while
        // it waits.
        let group_pd = self
            .shared
            .groups
            .lock()
            .unwrap()
            .get(&group)
            .map(|entry| entry.pd.clone());
        let connection = match group_pd {
            Some(pd) => self.rdma.accept_group_into(&pd, group)?,
            None => self.rdma.accept_group(group)?,
        };
        // The connection joins the group and, in the same lock hold,
        // gets every window operation owed to the group: they were
        // deferred because no connection was live, and this one is
        // the first through which the reader can access anything —
        // they take effect before its tuples are served, so before a
        // correct reader issues any access.
        let owed = {
            let mut groups = self.shared.groups.lock().unwrap();
            let entry = groups.entry(group).or_insert_with(|| GroupEntry {
                pd: connection.protection_domain(),
                connections: Vec::new(),
                bindings: HashMap::new(),
                owed: HashMap::new(),
            });
            entry.connections.push(connection);
            entry.apply_owed()
        };

        let exchange = owed.and_then(|()| self.shared.catalog_and_tuples(group));
        let (catalog, tuples) = match exchange {
            Ok(exchange) => exchange,
            Err(e) => {
                // Say why, then close: the reader turns this into its
                // session error, with the cause, instead of an
                // unexplained end of file after a handshake that
                // looked fine.
                let _ = channel.send(&Message::ServeError {
                    message: e.to_string(),
                });
                return Err(e);
            }
        };
        channel.send(&catalog)?;
        channel.send(&tuples)?;

        let session = SessionThread {
            shutdown: Arc::clone(&self.shutdown),
            channel,
            group,
            shared: self.shared.clone(),
        };
        self.sessions
            .push(thread::spawn(move || session.wait_for_updates()));
        Ok(())
    }
}

/// The open session of one accepted reader: its channel, kept for
/// update requests — and, in the future, provider-side notifications
/// — on a thread of its own.
struct SessionThread {
    shutdown: Arc<AtomicBool>,
    channel: Channel,
    group: u32,
    shared: Shared,
}

impl SessionThread {
    /// Serve the reader's update requests until the reader hangs up
    /// or the provider is dropped. A session waiting on a silent
    /// reader costs at most one message timeout at shutdown.
    fn wait_for_updates(mut self) {
        while !self.shutdown.load(Ordering::Relaxed) {
            let (catalog, tuples) = match self.channel.receive() {
                Ok(Message::Update) => match self.shared.catalog_and_tuples(self.group) {
                    Ok(exchange) => exchange,
                    Err(e) => {
                        // The same contract as the handshake: report
                        // why this update cannot be served, then
                        // close — the reader's next update opens a
                        // fresh session.
                        let _ = self.channel.send(&Message::ServeError {
                            message: e.to_string(),
                        });
                        return;
                    }
                },
                Ok(_) | Err(_) => return,
            };
            if self.channel.send(&catalog).is_err() || self.channel.send(&tuples).is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpStream;
    use std::time::Instant;

    /// The session service's accept loop must wait *on the
    /// listener*, waking the instant a connection arrives — never
    /// on a fixed sleep. A recovering reader's fresh session
    /// blocks reading its `Welcome` behind that wait, and the
    /// experiment's writer does not wait for the reader: a fixed
    /// sleep here prices every mid-run rendezvous up to the
    /// interval (observed in the field as readers frozen mid-run
    /// and barriers stalled on binds with no live queue pair).
    #[test]
    fn the_accept_wait_wakes_on_a_pending_connection() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let _ = listener.set_nonblocking(true);

        // The connection lands while the loop is already inside its
        // wait, as it would mid-run.
        let connector = thread::spawn(move || {
            thread::sleep(Duration::from_millis(25));
            let _ = TcpStream::connect(addr);
        });

        // The service loop's shape: a failed accept waits on the
        // listener itself, bounded by the shutdown-check interval.
        let started = Instant::now();
        loop {
            match listener.accept() {
                Ok(_) => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    assert!(rdma::poll_readable(listener.as_raw_fd(), SERVICE_POLL).unwrap());
                }
                Err(e) => panic!("the accept failed unexpectedly: {e}"),
            }
        }
        connector.join().unwrap();

        // The wake must beat the shutdown interval by a wide margin:
        // a fixed `sleep(SERVICE_POLL)` instead of the wait reports
        // ~100 ms here.
        let waited = started.elapsed();
        assert!(
            waited < Duration::from_millis(80),
            "the accept noticed the connection after {waited:?} — a wait, not a wake"
        );
    }
}
