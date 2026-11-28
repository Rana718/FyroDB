// Verified model of hash field expiration (src/storage/value/hash_volatile.rs,
// src/storage/hash_ttl/):
//   - a field is visible iff it exists and its deadline (if any) is in the future
//   - readers filter on the clock; `purge` physically removes expired fields
//   - HSET-style overwrites discard the field TTL
//   - the FieldExpiryIndex records each key's earliest deadline for the sweep
//
// Faithfulness: one field of one hash is modelled; fields are independent
// (no operation reads one field to decide another's TTL), so the per-field
// result lifts to whole hashes. `now` is the millisecond clock, which only
// moves forward. The index is modelled for one key: `tracked`/`deadline`
// mirror the map entry `track(key, next_field_deadline)` leaves behind.

use vstd::prelude::*;
verus! {

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Field {
    pub exists: bool,
    pub has_ttl: bool,
    /// absolute unix-ms deadline (meaningful when has_ttl)
    pub at: nat,
}

/// What every reader (HGET, HGETALL, HLEN, iterators) observes.
pub open spec fn visible(f: Field, now: nat) -> bool {
    f.exists && (!f.has_ttl || now < f.at)
}

pub open spec fn gone() -> Field {
    Field { exists: false, has_ttl: false, at: 0nat }
}

/// VolatileHash::purge for one field.
pub open spec fn purge(f: Field, now: nat) -> Field {
    if f.has_ttl && now >= f.at { gone() } else { f }
}

/// HSET / HMSET / HSETNX insert: value written, TTL discarded.
pub open spec fn hset(f: Field) -> Field {
    Field { exists: true, has_ttl: false, at: 0nat }
}

/// HEXPIRE family on a visible field with deadline `at` (code 1 or 2);
/// an invisible field is reported as -2 and left alone.
pub open spec fn hexpire(f: Field, at: nat, now: nat) -> Field {
    if !visible(f, now) {
        f
    } else if at <= now {
        gone()
    } else {
        Field { exists: true, has_ttl: true, at: at }
    }
}

/// HPERSIST on a visible field.
pub open spec fn hpersist(f: Field, now: nat) -> Field {
    if visible(f, now) { Field { exists: true, has_ttl: false, at: 0nat } } else { f }
}

// ------------------------------------------------------------------
// Visibility theorems
// ------------------------------------------------------------------

/// Purging never changes what readers see: it only reclaims memory for
/// fields that were already invisible. This is why lazy (reader-side)
/// expiry and active (sweep) expiry can run in any interleaving.
pub proof fn purge_is_unobservable(f: Field, now: nat)
    ensures
        visible(purge(f, now), now) == visible(f, now),
{
}

/// Expiry is permanent: a field invisible at t1 stays invisible at any
/// later t2 until it is written again.
pub proof fn expiry_is_permanent(f: Field, t1: nat, t2: nat)
    requires
        t1 <= t2,
        !visible(f, t1),
    ensures
        !visible(f, t2),
{
}

/// An overwrite always yields a visible, persistent field.
pub proof fn hset_is_visible_forever(f: Field, now: nat)
    ensures
        visible(hset(f), now),
        !hset(f).has_ttl,
{
}

/// A future deadline makes the field visible exactly until that deadline.
pub proof fn hexpire_window(f: Field, at: nat, now: nat, t: nat)
    requires
        visible(f, now),
        now < at,
        now <= t,
    ensures
        visible(hexpire(f, at, now), t) == (t < at),
{
}

/// A deadline at or before now deletes the field immediately (reply 2).
pub proof fn hexpire_past_deletes(f: Field, at: nat, now: nat, t: nat)
    requires
        at <= now,
        now <= t,
    ensures
        !visible(hexpire(f, at, now), t),
{
}

/// HEXPIRE on a missing or expired field changes nothing (reply -2).
pub proof fn hexpire_missing_is_noop(f: Field, at: nat, now: nat)
    requires
        !visible(f, now),
    ensures
        hexpire(f, at, now) == f,
{
}

/// HPERSIST keeps a visible field visible at every later time.
pub proof fn hpersist_is_permanent(f: Field, now: nat, t: nat)
    requires
        visible(f, now),
    ensures
        visible(hpersist(f, now), t),
{
}

// ------------------------------------------------------------------
// Sweep index soundness
// ------------------------------------------------------------------

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Tracked {
    pub field: Field,
    /// the key has an index entry
    pub tracked: bool,
    /// the entry's earliest deadline
    pub deadline: nat,
}

/// The index never under-reports: a field with a TTL is tracked with a
/// deadline no later than its own.
pub open spec fn index_sound(s: Tracked) -> bool {
    s.field.has_ttl ==> (s.tracked && s.deadline <= s.field.at)
}

/// `after_hash_mutation`: every write path re-tracks the key with the
/// hash's earliest remaining deadline (or drops the entry).
pub open spec fn retrack(f: Field) -> Tracked {
    Tracked { field: f, tracked: f.has_ttl, deadline: if f.has_ttl { f.at } else { 0nat } }
}

/// `FieldExpiryIndex::due(now)` selects this key.
pub open spec fn due(s: Tracked, now: nat) -> bool {
    s.tracked && s.deadline <= now
}

pub proof fn retrack_is_sound(f: Field)
    ensures
        index_sound(retrack(f)),
{
}

/// Writes that bypass the index (plain HSET on a volatile hash) only
/// remove TTLs, which can never make a sound index unsound.
pub proof fn hset_keeps_index_sound(s: Tracked)
    requires
        index_sound(s),
    ensures
        index_sound(Tracked { field: hset(s.field), tracked: s.tracked, deadline: s.deadline }),
{
}

/// Sweep completeness: every field whose deadline has passed belongs to a
/// key the sweep will visit, so expired fields are eventually reclaimed.
pub proof fn sweep_finds_every_expired_field(s: Tracked, now: nat)
    requires
        index_sound(s),
        s.field.has_ttl,
        s.field.at <= now,
    ensures
        due(s, now),
{
}

/// Sweeping a due key purges the field and leaves a sound index behind.
pub proof fn sweep_step_is_sound(s: Tracked, now: nat)
    requires
        index_sound(s),
        due(s, now),
    ensures
        index_sound(retrack(purge(s.field, now))),
        visible(purge(s.field, now), now) == visible(s.field, now),
{
}

} // verus!
