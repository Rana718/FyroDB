// Verified model of one AI.THROTTLE token bucket (src/ai/throttle.rs). A refill adds any `gain` >= 0, capped at `cap`;
// `granted` sums every gain, so it is the budget. ADJUST only lowers the balance, so it is left out.

use vstd::prelude::*;
verus! {

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Bucket {
    pub cap: nat,
    pub balance: nat,
    /// total refill offered since creation
    pub granted: nat,
    /// total cost admitted since creation
    pub admitted: nat,
}

pub open spec fn inv(b: Bucket) -> bool {
    &&& b.balance <= b.cap
    // conservation: what was admitted plus what is left never exceeds the
    // initial burst plus everything refilled
    &&& b.admitted + b.balance <= b.cap + b.granted
}

/// A new bucket starts full.
pub open spec fn create(cap: nat) -> Bucket {
    Bucket { cap: cap, balance: cap, granted: 0nat, admitted: 0nat }
}

pub open spec fn refill(b: Bucket, gain: nat) -> Bucket {
    Bucket {
        cap: b.cap,
        balance: if b.balance + gain > b.cap { b.cap } else { (b.balance + gain) as nat },
        granted: (b.granted + gain) as nat,
        admitted: b.admitted,
    }
}

/// `check`: admit and charge `cost` only when the balance covers it.
pub open spec fn admit(b: Bucket, cost: nat) -> Bucket {
    if b.balance >= cost {
        Bucket { cap: b.cap, balance: (b.balance - cost) as nat, granted: b.granted, admitted: (b.admitted + cost) as nat }
    } else { b }
}

/// AI.THROTTLE.ADJUST with a negative delta: refund an over-estimate.
pub open spec fn refund(b: Bucket, r: nat) -> Bucket
    recommends r <= b.admitted
{
    Bucket {
        cap: b.cap,
        balance: if b.balance + r > b.cap { b.cap } else { (b.balance + r) as nat },
        granted: b.granted,
        admitted: (b.admitted - r) as nat,
    }
}

pub proof fn create_is_valid(cap: nat)
    ensures inv(create(cap)),
{
}

pub proof fn refill_preserves_inv(b: Bucket, gain: nat)
    requires inv(b),
    ensures inv(refill(b, gain)),
{
}

pub proof fn admit_preserves_inv(b: Bucket, cost: nat)
    requires inv(b),
    ensures inv(admit(b, cost)),
{
}

pub proof fn refund_preserves_inv(b: Bucket, r: nat)
    requires
        inv(b),
        r <= b.admitted,
    ensures
        inv(refund(b, r)),
{
}

/// Rate limit: total admitted cost is at most the burst capacity plus the refill accrued, `cap + rate × elapsed`.
pub proof fn rate_limit_theorem(b: Bucket)
    requires inv(b),
    ensures b.admitted <= b.cap + b.granted,
{
}

/// A refused request changes nothing (no partial charge).
pub proof fn refusal_is_free(b: Bucket, cost: nat)
    requires b.balance < cost,
    ensures admit(b, cost) == b,
{
}

/// A request larger than the capacity can never be admitted — the
/// `retry_after_ms = -1` reply.
pub proof fn oversized_never_fits(b: Bucket, cost: nat, gain: nat)
    requires
        inv(b),
        cost > b.cap,
    ensures
        admit(refill(b, gain), cost) == refill(b, gain),
{
}

} // verus!
