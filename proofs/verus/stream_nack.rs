// Verified model of XNACK and consumer-group delivery for one stream entry
// (src/storage/stream.rs `ConsumerGroup`, src/storage/stream/nack.rs):
//   - group PEL entry + the owner consumer's PEL set (`owner_pel`)
//   - the group's redelivery queue `nacked` (id -> delivery count)
//   - read_group_new delivers nacked entries before new ones
//
// Faithfulness: entries are independent in every transition below (each
// RMW touches one id), so one entry's state machine is the whole protocol
// per id. All transitions run under the key's write lock in the real code,
// so each is one atomic step here. A transition whose guard fails is a
// no-op, matching the code (e.g. XNACK by a non-owner releases nothing).

use vstd::prelude::*;
verus! {

#[derive(Copy, Clone, PartialEq, Eq)]
pub enum Loc {
    /// after last_delivered: not yet handed to anyone
    Undelivered,
    /// in the group PEL, owned by `owner`
    Pending,
    /// released by XNACK, waiting in `nacked`
    Nacked,
    /// acknowledged: in neither structure
    Acked,
}

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Entry {
    pub loc: Loc,
    pub owner: nat,
    /// the owner consumer's PEL set contains this id
    pub owner_pel: bool,
    pub deliveries: nat,
}

pub open spec fn inv(e: Entry) -> bool {
    // PEL and consumer PEL agree, and nothing else holds the id
    &&& (e.owner_pel <==> e.loc == Loc::Pending)
    &&& (e.loc == Loc::Undelivered ==> e.deliveries == 0nat)
    &&& (e.loc == Loc::Pending ==> e.deliveries >= 1nat)
}

pub open spec fn fresh() -> Entry {
    Entry { loc: Loc::Undelivered, owner: 0nat, owner_pel: false, deliveries: 0nat }
}

/// XREADGROUP > picking a new entry.
pub open spec fn deliver_new(e: Entry, c: nat) -> Entry {
    if e.loc == Loc::Undelivered {
        Entry { loc: Loc::Pending, owner: c, owner_pel: true, deliveries: 1nat }
    } else { e }
}

/// XREADGROUP > picking a nacked entry (always before new ones).
pub open spec fn redeliver(e: Entry, c: nat) -> Entry {
    if e.loc == Loc::Nacked {
        Entry { loc: Loc::Pending, owner: c, owner_pel: true, deliveries: (e.deliveries + 1nat) as nat }
    } else { e }
}

/// XNACK by consumer `c`; `reset` is RETRYCOUNT n, else the count is kept.
pub open spec fn nack(e: Entry, c: nat, reset: bool, n: nat) -> Entry {
    if e.loc == Loc::Pending && e.owner == c {
        Entry { loc: Loc::Nacked, owner: e.owner, owner_pel: false, deliveries: if reset { n } else { e.deliveries } }
    } else { e }
}

/// XACK: drops the id from the PEL or from the redelivery queue.
pub open spec fn ack(e: Entry) -> Entry {
    if e.loc == Loc::Pending || e.loc == Loc::Nacked {
        Entry { loc: Loc::Acked, owner: e.owner, owner_pel: false, deliveries: e.deliveries }
    } else { e }
}

/// XCLAIM / XAUTOCLAIM moving ownership to `c`.
pub open spec fn claim(e: Entry, c: nat) -> Entry {
    if e.loc == Loc::Pending {
        Entry { loc: Loc::Pending, owner: c, owner_pel: true, deliveries: (e.deliveries + 1nat) as nat }
    } else { e }
}

pub proof fn fresh_is_valid()
    ensures inv(fresh()),
{
}

pub proof fn every_transition_preserves_inv(e: Entry, c: nat, reset: bool, n: nat)
    requires
        inv(e),
    ensures
        inv(deliver_new(e, c)),
        inv(redeliver(e, c)),
        inv(nack(e, c, reset, n)),
        inv(ack(e)),
        inv(claim(e, c)),
{
}

/// Only the owner can release an entry; anyone else's XNACK is a no-op.
pub proof fn nack_requires_ownership(e: Entry, c: nat, reset: bool, n: nat)
    requires
        e.owner != c,
    ensures
        nack(e, c, reset, n) == e,
{
}

/// Zero-lag redelivery: a released entry is immediately deliverable to any
/// consumer (no idle timeout, no XAUTOCLAIM needed).
pub proof fn nacked_entry_is_immediately_deliverable(e: Entry, owner: nat, other: nat)
    requires
        inv(e),
        e.loc == Loc::Pending,
        e.owner == owner,
    ensures
        redeliver(nack(e, owner, false, 0nat), other).loc == Loc::Pending,
        redeliver(nack(e, owner, false, 0nat), other).owner == other,
        redeliver(nack(e, owner, false, 0nat), other).deliveries == e.deliveries + 1,
{
}

/// Without RETRYCOUNT the delivery counter never decreases, so
/// dead-letter policies based on it stay sound across NACKs.
pub proof fn deliveries_monotone_without_reset(e: Entry, c: nat)
    requires
        inv(e),
    ensures
        deliver_new(e, c).deliveries >= e.deliveries,
        redeliver(e, c).deliveries >= e.deliveries,
        nack(e, c, false, 0nat).deliveries == e.deliveries,
        ack(e).deliveries == e.deliveries,
        claim(e, c).deliveries >= e.deliveries,
{
}

/// No lost message: a delivered entry leaves the PEL / redelivery queue
/// only through XACK.
pub proof fn only_ack_finishes(e: Entry, c: nat, reset: bool, n: nat)
    requires
        e.loc == Loc::Pending || e.loc == Loc::Nacked,
    ensures
        deliver_new(e, c).loc != Loc::Acked && deliver_new(e, c).loc != Loc::Undelivered,
        redeliver(e, c).loc != Loc::Acked && redeliver(e, c).loc != Loc::Undelivered,
        nack(e, c, reset, n).loc != Loc::Acked && nack(e, c, reset, n).loc != Loc::Undelivered,
        claim(e, c).loc != Loc::Acked && claim(e, c).loc != Loc::Undelivered,
        ack(e).loc == Loc::Acked,
{
}

/// Acknowledged is final: no later delivery, release or claim revives it.
pub proof fn acked_is_final(e: Entry, c: nat, reset: bool, n: nat)
    requires
        e.loc == Loc::Acked,
    ensures
        deliver_new(e, c) == e,
        redeliver(e, c) == e,
        nack(e, c, reset, n) == e,
        claim(e, c) == e,
        ack(e) == e,
{
}

} // verus!
