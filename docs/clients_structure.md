# `src/clients.rs` — structure map

The client side: `RemoteMemorySession` talks to a remote
[`SharedMemoryProvider`](../src/providers.rs), hands out `RemoteMemoryRegion`
handles, and moves data over RDMA without ever registering memory per call.

Mental model in one line: **a group = one TCP channel + one RDMA connection +
one `GroupConnection` slot**; handles and the session share the slot via an
`Rc`, so a `reconnect` swaps the wire *inside* the slot and every outstanding
handle sees the fresh connection. The plot is ASCII (monospace); the sequences
are Mermaid, rendered on GitHub.

## The plot — who owns what

```text
                        user code — plain values, one thread (no Arc on this side)
                              │ owns
                              ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ RemoteMemorySession — the client (pub)                                       │
├──────────────────────────────────────────────────────────────────────────────┤
│ addr: RemoteMemoryProviderAddr · staging_capacity: Cell<usize>               │
│ channels:    { group → Channel }          TCP control plane (meta.rs)        │
│ connections: { group → Rc<RefCell<GroupConnection>> }   RDMA data plane      │
│ regions:     { name → RegionEntry }       catalog cache, from exchanges      │
├──────────────────────────────────────────────────────────────────────────────┤
│ new · with_staging_capacity · staging_capacity · set_staging_capacity        │
│ inline_cap · register_buffer · register_buffer_typed · find_remote_by_name   │
│ join_and_fetch · reconnect · ingest (pub(crate), tests)                      │
└─────────────────┬───────────────────────────────────────────┬────────────────┘
                  │ connections[g] — a clone                  │ find_remote_by_name:
                  │ of the group's Rc                         │ copies the tuple out of
                  │ (one per group)                           │ "regions", mints the handle
                  ▼                                           ▼
   ┌─────────────────────────────────────┐            ┌─────────────────────────────────────────┐
   │ GroupConnection — the slot          │            │ RemoteMemoryRegion (pub, Clone)         │
   │ (pub(crate), one per group)         │            │ — a handle: copied tuple + slot         │
   ├─────────────────────────────────────┤            ├─────────────────────────────────────────┤
   │ staging: Option<Staging>            │◄───────────│ connection: Rc<RefCell<GroupConnection>>│
   │ connection: Option<rdma::Conn>      │ (same Rc)│ │ remote_addr · size · rkey               │
   │ capacity: usize                     │          │ │ group · elem_size/align/type            │
   │ generation: u32                     │          │ ├─────────────────────────────────────────┤
   ├─────────────────────────────────────┤          │ │ read · read_into · read_typed           │
   │ empty · with_capacity · get         │          │ │ read_into_typed · write ·               │
   │ read_into_ptr · write_from_ptr      │          │ │   write_typed                           │
   │ (the raw-pointer engines)           │          │ │ read_into_registered ·                  │
   └────────┬─────────────────┬──────────┘          │ │ write_from_registered                   │
            │ owns            │ owns                │ └─────────────────────────────────────────┘
            │ (staging:       │ (the QP, the PD,    │
            │  bounce pool)   │  the inline budget) │
            ▼                 │                     │ ┌─────────────────────────────────────────┐
   ┌─────────────────────────┐│                     │ │ RegisteredBuffer<T> (pub)               │
   │ Staging — bounce pool   ││                     │ │ — zero-copy buffer, own MR              │
   │ mr: rdma::MemoryRegion  ││                     │ ├─────────────────────────────────────────┤
   │ buf: Vec<u8> (pinned)   ││                     │ │ group · generation: Cell<u32>           │
   └─────────────────────────┘│                     └─│ connection: Rc<RefCell<GroupConn…>>     │
                              │                       │ mr: RefCell<Option<MemoryRegion>>       │
                              ▼                       │ buf: Vec<T>                             │
   ┌─────────────────────────────────────┐            ├─────────────────────────────────────────┤
   │ rdma::Connection — src/rdma         │            │ group · len · is_empty                  │
   │ the group's QP, in its PD           │            │ as_slice · as_mut_slice                 │
   ├─────────────────────────────────────┤            │ registered — re-registers when          │
   │ inline_cap — the device's           │            │  the generation changes                 │
   │  inline budget, per conn            │            └─────────────────────────────────────────┘
   │ read · write · write_inline         │
   │ register_addr — pools/buffers       │
   └─────────────────────────────────────┘

   Staging.mr and RegisteredBuffer.mr are registered in the rdma::Connection's protection domain
   (register_addr): a connection replacement — the fresh session of join_and_fetch/reconnect —
   bumps generation, the pool is dropped, and RegisteredBuffers re-register on their next use.
```

Reading notes:

- **Solid arrows** (`│ ▼ ◄`) are ownership/references; the three boxes holding
  `Rc<RefCell<GroupConnection>>` — the session's `connections` map,
  `RemoteMemoryRegion`, `RegisteredBuffer` — share **one** cell: the bus
  labeled `same Rc` connects all three to the slot.
- A group with **no entry in `channels` is in the fresh-session state** (never
  joined, failed exchange, or `reconnect`): the next `join_and_fetch` runs the
  whole session again.
- `Staging` is *not* a second connection: it is a pre-registered bounce buffer
  (`mr` + `buf`). The only RDMA connection is the `rdma::Connection` in the
  slot. Drop order inside the slot matters: `staging` is declared before
  `connection` so the pool's MR deregisters while its PD is still alive.

### Cache shapes (`regions`, filled by every exchange)

```text
RegionEntry (one per name)                      GroupTuple (per region+group)
  id · elem_size · elem_align · elem_type         remote_addr · size · rkey
  groups: { group → GroupTuple }                  — copied into the handle by
                                                    find_remote_by_name;
                                                    refreshed by each exchange
```

A fresh `id` under a known name is a re-registration: the entry resets, all its
per-group bindings die.

## Data paths at a glance

| Operation | Path | Local copies | Registration |
|---|---|---|---|
| `read`, `read_into`, `read_typed`, `read_into_typed` | staging pool, chunked at pool size | 1 per chunk | pool, once per connection |
| `write`/`write_typed` ≤ `inline_cap(group)` | inline (`IBV_SEND_INLINE`) | 0 | none at all |
| `write`/`write_typed` > inline budget | staging pool, chunked | 1 per chunk | pool, once per connection |
| `read_into_registered` / `write_from_registered` | the buffer's own MR | 0 | buffer, once per generation |

## Sequences

### 1 · Create the session

```mermaid
sequenceDiagram
    autonumber
    participant App
    App->>App: RemoteMemorySession::new(addr)
    Note right of App: stores addr · empty channels/connections/regions maps · staging pool capacity 1 MiB (with_staging_capacity)
    Note right of App: nothing connects — construction is infallible and needs no hardware · the first join_and_fetch does all the connecting
```

### 2 · Join a group — `join_and_fetch(group)`

```mermaid
sequenceDiagram
    autonumber
    participant App
    participant S as RemoteMemorySession
    participant P as Provider

    App->>S: join_and_fetch(group)
    S->>S: connections: get-or-create the group's slot (at the current staging capacity)
    alt channels[group] exists — a session already ran
        S->>P: Update (over the group's open TCP channel)
        P-->>S: Metadata — the full region catalog
        P-->>S: Tuples{group} — the group's region tuples
        Note over S: channel goes back into the map
    else no entry — fresh session
        S->>P: TCP connect · Hello{version}
        P-->>S: Welcome{version} — checked against PROTOCOL_VERSION
        S->>P: WantGroup{group}
        Note over S,P: rendezvous — the provider now accepts into the group's protection domain
        S->>S: rdma::Connection::connect_group(addr, group) — the group rides in the connect's private data, matched against the session's
        S->>S: swap the slot: drop staging pool · connection = new · generation += 1
        P-->>S: Metadata
        P-->>S: Tuples{group}
        Note over S: the channel enters the map — kept for re-requests
    end
    opt the exchange cannot be served
        P-->>S: ServeError{reason} — becomes the error, the session closes (no channel kept)
    end
    S->>S: ingest: refresh regions (drop names gone from the catalog · reset re-registered ids · store the group's tuples)
    S-->>App: Ok(())
    Note over S: reconnect(group) = forget the channel entry, then this — the fresh path replaces a failed connection · refresh alone never touches the wire
```

### 3 · Obtain a region — `find_remote_by_name(name, group)`

```mermaid
sequenceDiagram
    autonumber
    participant App
    participant S as RemoteMemorySession
    App->>S: find_remote_by_name(name, group)
    S->>S: regions cache: entry by name? — else GetRegionError::NotFound
    S->>S: entry.groups[group]? — else GetRegionError::Unavailable (join_and_fetch first)
    S->>S: connections map: the group's slot (an empty slot only if the cache was filled without a session — the tests)
    S-->>App: RemoteMemoryRegion{connection: Rc→slot, remote_addr, size, rkey, group, elem layout}
    Note over App: purely local — no network; the handle is copied tuple data plus a clone of the group's Rc
```

### 4 · Read — `region.read(offset, size)`

```mermaid
sequenceDiagram
    autonumber
    participant App
    participant R as RemoteMemoryRegion
    participant G as GroupConnection
    participant D as rdma::Connection

    App->>R: read(offset, size)
    R->>R: bounds: offset + size ≤ region size
    R->>G: borrow slot · read_into_ptr(dst, size, remote_addr+offset, rkey)
    G->>G: connection present? — else "join_and_fetch required" · size 0 rejected
    opt first unregistered op through this connection
        G->>D: create_staging — register the pool once, in the connection's PD
    end
    loop chunks of min(size, pool capacity)
        G->>D: one-sided READ: staging.mr ← (remote_addr + done, rkey, chunk)
        Note over D: the local RNIC DMAs from the remote's memory — the remote's CPU is never involved
        G->>G: memcpy: staging.buf → caller's dst
    end
    G-->>R: Ok
    R-->>App: Ok(Vec<u8>) — staged, one local copy per chunk
```

### 5 · Write — `region.write(offset, buf)`

```mermaid
sequenceDiagram
    autonumber
    participant App
    participant R as RemoteMemoryRegion
    participant G as GroupConnection
    participant D as rdma::Connection

    App->>R: write(offset, buf)
    R->>R: bounds: offset + buf.len() ≤ region size
    R->>G: borrow slot · write_from_ptr(src, len, remote_addr+offset, rkey)
    G->>G: connection present? · len 0 rejected
    alt len ≤ inline_cap — the device's inline budget
        G->>D: inline WRITE — payload read straight out of the caller's memory
        Note over D: no copy, no registration, no pool
    else len > inline_cap
        opt first time
            G->>D: create_staging — as in the read path
        end
        loop chunks of min(len, pool capacity)
            G->>G: memcpy: caller's src → staging.buf
            G->>D: one-sided WRITE: (remote_addr + done, rkey) ← staging.mr
        end
    end
    G-->>R: Ok
    R-->>App: Ok(())
```

The registered variants (`read_into_registered`, `write_from_registered`) touch
neither the pool nor the registration path: the device moves data between the
region and the `RegisteredBuffer`'s own MR (registered once per generation;
small writes still go inline, read straight out of the registered buffer).

## Invariants worth remembering

- One group = one TCP channel + one RDMA connection + one slot; **no entry in
  `channels` means the next `join_and_fetch` runs a fresh session**.
- The slot is a single `Rc<RefCell<…>>` shared by the `connections` map and
  every handle — `reconnect` swaps the `rdma::Connection` inside it, so
  outstanding handles heal without being re-fetched.
- No data operation registers memory per call: staged reads/writes pay one
  local copy per chunk, inline writes and registered buffers pay none.
- `generation` is the slot's epoch: bumped on connection replacement, it is
  what makes the pool drop and `RegisteredBuffer`s re-register.
- `find_remote_by_name` is a pure cache lookup; a missing binding for the
  group is `GetRegionError::Unavailable` — join first.
- Typed operations are a **layout** check (`RemoteSafe`: size + alignment);
  type identity between the two processes is the user's responsibility.
- Zero-length reads and writes are rejected before the device is touched.
