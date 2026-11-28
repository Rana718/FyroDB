// Verified model of the copy-on-write vector-set payload
// (src/storage/vset/mod.rs: `VectorSet { core: Arc<VsetCore> }`):
//   - `clone` (snapshot sink, COPY, GET-style clones) shares the payload and
//     bumps the Arc strong count
//   - `core_mut` mutates in place only when the count is 1; otherwise it
//     rebuilds a private payload (`deep_clone`) and mutates that
//
// The HNSW graph uses interior mutability (insert takes &self), so the
// safety argument cannot come from the borrow checker alone: it is this
// protocol that guarantees a snapshot never observes a later write.
//
// Faithfulness: one live handle (the keyspace value) and one snapshot
// handle are modelled; additional clones only raise `refs` further, which
// strengthens the "refs > 1 ⇒ copy" branch. `version` counts mutations of
// a payload; payload ids are allocation identities.

use vstd::prelude::*;
verus! {

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct World {
    /// payload the keyspace value points at
    pub live_id: nat,
    pub live_version: nat,
    /// Arc strong count of the live payload
    pub live_refs: nat,
    /// a snapshot handle exists
    pub snap_alive: bool,
    /// payload the snapshot points at, and the version it captured
    pub snap_id: nat,
    pub snap_version: nat,
    /// version currently stored in the snapshot's payload
    pub snap_payload_version: nat,
    /// next fresh allocation id
    pub next_id: nat,
}

pub open spec fn shares(w: World) -> bool {
    w.snap_alive && w.snap_id == w.live_id
}

pub open spec fn inv(w: World) -> bool {
    &&& w.live_refs >= 1nat
    // the Arc count reflects the sharing snapshot
    &&& (shares(w) ==> w.live_refs == 2nat)
    &&& (!shares(w) ==> w.live_refs == 1nat)
    // a live snapshot's payload still holds the version it captured
    &&& (w.snap_alive ==> w.snap_payload_version == w.snap_version)
    &&& (shares(w) ==> w.live_version == w.snap_version)
    // fresh ids are fresh
    &&& w.next_id > w.live_id
    &&& w.next_id > w.snap_id
}

/// Taking a snapshot: `Clone` on the handle.
pub open spec fn snapshot(w: World) -> World {
    World {
        live_id: w.live_id,
        live_version: w.live_version,
        live_refs: (w.live_refs + 1nat) as nat,
        snap_alive: true,
        snap_id: w.live_id,
        snap_version: w.live_version,
        snap_payload_version: w.live_version,
        next_id: w.next_id,
    }
}

/// Dropping the snapshot.
pub open spec fn drop_snapshot(w: World) -> World {
    World {
        live_id: w.live_id,
        live_version: w.live_version,
        live_refs: if shares(w) { (w.live_refs - 1nat) as nat } else { w.live_refs },
        snap_alive: false,
        snap_id: w.snap_id,
        snap_version: w.snap_version,
        snap_payload_version: w.snap_payload_version,
        next_id: w.next_id,
    }
}

/// `core_mut()` followed by one mutation (VADD / VREM / VSETATTR).
pub open spec fn mutate(w: World) -> World {
    if w.live_refs > 1nat {
        // Arc::get_mut fails: deep_clone into a fresh payload, mutate it.
        // The old payload keeps its version and loses one reference.
        World {
            live_id: w.next_id,
            live_version: (w.live_version + 1nat) as nat,
            live_refs: 1nat,
            snap_alive: w.snap_alive,
            snap_id: w.snap_id,
            snap_version: w.snap_version,
            snap_payload_version: w.snap_payload_version,
            next_id: (w.next_id + 1nat) as nat,
        }
    } else {
        // Uniquely owned: mutate in place.
        World {
            live_id: w.live_id,
            live_version: (w.live_version + 1nat) as nat,
            live_refs: w.live_refs,
            snap_alive: w.snap_alive,
            snap_id: w.snap_id,
            snap_version: w.snap_version,
            snap_payload_version: w.snap_payload_version,
            next_id: w.next_id,
        }
    }
}

pub proof fn snapshot_preserves_inv(w: World)
    requires
        inv(w),
        !w.snap_alive,
    ensures
        inv(snapshot(w)),
{
}

pub proof fn drop_snapshot_preserves_inv(w: World)
    requires
        inv(w),
        w.snap_alive,
    ensures
        inv(drop_snapshot(w)),
{
}

pub proof fn mutate_preserves_inv(w: World)
    requires
        inv(w),
    ensures
        inv(mutate(w)),
{
}

/// Snapshot isolation: a mutation never changes the version a live
/// snapshot observes, and afterwards the two no longer share a payload.
pub proof fn snapshot_isolation_theorem(w: World)
    requires
        inv(w),
        w.snap_alive,
    ensures
        mutate(w).snap_payload_version == w.snap_version,
        !shares(mutate(w)),
{
}

/// In-place mutation happens only on an unshared payload.
pub proof fn in_place_only_when_unique(w: World)
    requires
        inv(w),
        mutate(w).live_id == w.live_id,
    ensures
        !shares(w),
        w.live_refs == 1nat,
{
}

} // verus!
