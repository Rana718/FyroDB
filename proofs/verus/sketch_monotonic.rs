// Verified models for the probabilistic structures (src/storage/sketch/):
//   1. Bloom filter: no false negatives — an inserted item is reported
//      present after any later sequence of inserts and layer growth
//   2. Cuckoo kick-out: the undo trail restores every displaced
//      fingerprint when insertion fails, so a full filter loses nothing
//   3. Count-Min Sketch: estimates never undercount
//
// Faithfulness:
//   - Bloom: for a fixed item x with k probe bits in its layer, `set` counts
//     how many of them are 1. Inserts only OR bits in, so `set` never
//     decreases; contains(x) is `set == k` for some layer, and scaling only
//     appends layers (existing layers are never cleared or rebuilt).
//   - Cuckoo: each kick is one swap between a bucket slot and the carried
//     fingerprint; `insert_into` records (bucket, slot, old) and replays the
//     trail in reverse on failure. Two kicks are modelled; each step is an
//     involution, so longer trails reduce to this by induction on length.
//   - CMS: for one item and one row, the counter accumulates the item's own
//     increments plus colliding items' increments; the estimate is the min
//     over rows of such counters.

use vstd::prelude::*;
verus! {

// ------------------------------------------------------------------
// 1. Bloom: no false negatives
// ------------------------------------------------------------------

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Probe {
    /// probe bits of item x in its layer (k)
    pub k: nat,
    /// how many of them are currently set
    pub set: nat,
}

pub open spec fn bloom_inv(p: Probe) -> bool {
    p.set <= p.k
}

pub open spec fn contains(p: Probe) -> bool {
    p.set == p.k
}

/// BF.ADD x: every probe bit of x becomes 1.
pub open spec fn insert_self(p: Probe) -> Probe {
    Probe { k: p.k, set: p.k }
}

/// BF.ADD y: may set some of x's bits (collisions), never clears any.
pub open spec fn insert_other(p: Probe, newly_set: nat) -> Probe {
    Probe { k: p.k, set: if p.set + newly_set > p.k { p.k } else { (p.set + newly_set) as nat } }
}

pub proof fn inserting_makes_present(p: Probe)
    ensures
        contains(insert_self(p)),
        bloom_inv(insert_self(p)),
{
}

pub proof fn other_inserts_preserve_inv(p: Probe, newly_set: nat)
    requires bloom_inv(p),
    ensures bloom_inv(insert_other(p, newly_set)),
{
}

/// No false negatives: once present, an item stays present no matter what
/// is inserted afterwards.
pub proof fn no_false_negatives(p: Probe, newly_set: nat)
    requires
        bloom_inv(p),
        contains(p),
    ensures
        contains(insert_other(p, newly_set)),
{
}

// ------------------------------------------------------------------
// 2. Cuckoo kick-out rollback
// ------------------------------------------------------------------

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Kicks {
    /// victim slot in the first bucket visited
    pub a: nat,
    /// victim slot in the second bucket visited
    pub b: nat,
    /// fingerprint currently being carried
    pub carried: nat,
}

/// One kick: swap the carried fingerprint with the victim in bucket a.
pub open spec fn kick_a(s: Kicks) -> Kicks {
    Kicks { a: s.carried, b: s.b, carried: s.a }
}

pub open spec fn kick_b(s: Kicks) -> Kicks {
    Kicks { a: s.a, b: s.carried, carried: s.b }
}

/// Every kick conserves the fingerprints in play (slots + carried).
pub proof fn kick_conserves_fingerprints(s: Kicks)
    ensures
        kick_a(s).a + kick_a(s).b + kick_a(s).carried == s.a + s.b + s.carried,
        kick_b(s).a + kick_b(s).b + kick_b(s).carried == s.a + s.b + s.carried,
        kick_a(s).carried == s.a && kick_a(s).a == s.carried,
        kick_b(s).carried == s.b && kick_b(s).b == s.carried,
{
}

/// A kick is its own inverse.
pub proof fn kick_is_involution(s: Kicks)
    ensures
        kick_a(kick_a(s)) == s,
        kick_b(kick_b(s)) == s,
{
}

/// Replaying the trail in reverse restores the filter exactly: the
/// fingerprint that started the insertion is carried again and every
/// bucket slot holds its original fingerprint — nothing is lost when the
/// filter reports "full".
pub proof fn rollback_restores_state(s: Kicks)
    ensures
        kick_a(kick_b(kick_b(kick_a(s)))) == s,
{
}

// ------------------------------------------------------------------
// 3. Count-Min Sketch: never undercounts
// ------------------------------------------------------------------

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Row {
    /// this item's true count
    pub own: nat,
    /// increments of other items hashing to the same counter
    pub noise: nat,
}

pub open spec fn counter(r: Row) -> nat {
    (r.own + r.noise) as nat
}

pub open spec fn min2(x: nat, y: nat) -> nat {
    if x < y { x } else { y }
}

/// Every row counter is at least the true count.
pub proof fn row_never_undercounts(r: Row)
    ensures counter(r) >= r.own,
{
}

/// The CMS estimate (min over rows; two rows shown, the min of more rows
/// is a fold of `min2`) is at least the true count.
pub proof fn estimate_never_undercounts(r1: Row, r2: Row)
    requires r1.own == r2.own,
    ensures min2(counter(r1), counter(r2)) >= r1.own,
{
}

/// CMS.INCRBY of the item raises every row and therefore the estimate.
pub proof fn incrby_raises_estimate(r1: Row, r2: Row, n: nat)
    requires r1.own == r2.own,
    ensures
        min2(
            counter(Row { own: (r1.own + n) as nat, noise: r1.noise }),
            counter(Row { own: (r2.own + n) as nat, noise: r2.noise }),
        ) >= r1.own + n,
{
}

} // verus!
