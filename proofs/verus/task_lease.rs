// Verified model of the AI.TASK blackboard lease protocol for one task
// (src/ai/blackboard.rs): ready zset, leased zset scored by deadline, owner
// recorded in the meta hash.
//
// Faithfulness: every AI.TASK command runs under the exclusive command
// guard (registry flag `atomic`), so each operation is one atomic step on
// the board. `claim` first requeues expired leases (modelled by `expire`),
// then pops from `ready`; the pop takes each task at most once. Tasks are
// independent, so one task's state machine covers the board.

use vstd::prelude::*;
verus! {

#[derive(Copy, Clone, PartialEq, Eq)]
pub enum Status {
    Ready,
    Leased,
    Done,
}

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Task {
    pub status: Status,
    pub owner: nat,
    /// lease deadline, unix ms
    pub deadline: nat,
    pub attempts: nat,
}

pub open spec fn inv(t: Task) -> bool {
    t.status == Status::Leased ==> t.attempts >= 1nat
}

pub open spec fn pushed() -> Task {
    Task { status: Status::Ready, owner: 0nat, deadline: 0nat, attempts: 0nat }
}

/// Lease expiry (`requeue_expired`).
pub open spec fn expire(t: Task, now: nat) -> Task {
    if t.status == Status::Leased && t.deadline <= now {
        Task { status: Status::Ready, owner: t.owner, deadline: t.deadline, attempts: t.attempts }
    } else { t }
}

/// AI.TASK.CLAIM by `c` with `lease` ms (after expiry processing).
pub open spec fn claim(t: Task, c: nat, now: nat, lease: nat) -> Task {
    if t.status == Status::Ready {
        Task { status: Status::Leased, owner: c, deadline: (now + lease) as nat, attempts: (t.attempts + 1nat) as nat }
    } else { t }
}

/// AI.TASK.ACK by `c`.
pub open spec fn ack(t: Task, c: nat) -> Task {
    if t.status == Status::Leased && t.owner == c {
        Task { status: Status::Done, owner: t.owner, deadline: t.deadline, attempts: t.attempts }
    } else { t }
}

/// AI.TASK.NACK by `c`: back to ready at its original queue position.
pub open spec fn nack(t: Task, c: nat) -> Task {
    if t.status == Status::Leased && t.owner == c {
        Task { status: Status::Ready, owner: t.owner, deadline: t.deadline, attempts: t.attempts }
    } else { t }
}

/// AI.TASK.EXTEND by `c`.
pub open spec fn extend(t: Task, c: nat, now: nat, lease: nat) -> Task {
    if t.status == Status::Leased && t.owner == c {
        Task { status: Status::Leased, owner: t.owner, deadline: (now + lease) as nat, attempts: t.attempts }
    } else { t }
}

pub proof fn transitions_preserve_inv(t: Task, c: nat, now: nat, lease: nat)
    requires
        inv(t),
    ensures
        inv(expire(t, now)),
        inv(claim(t, c, now, lease)),
        inv(ack(t, c)),
        inv(nack(t, c)),
        inv(extend(t, c, now, lease)),
{
}

/// Mutual exclusion: while a lease is live, a second claimer gets nothing
/// and the original holder keeps the task.
pub proof fn no_double_claim(t: Task, a: nat, b: nat, now: nat, later: nat, lease: nat)
    requires
        t.status == Status::Ready,
        lease >= 1nat,
        later < now + lease,
    ensures
        claim(expire(claim(t, a, now, lease), later), b, later, lease).owner == a,
        claim(expire(claim(t, a, now, lease), later), b, later, lease).status == Status::Leased,
{
}

/// Only the lease holder can complete, release or extend a task.
pub proof fn holder_only(t: Task, c: nat, now: nat, lease: nat)
    requires
        t.owner != c,
    ensures
        ack(t, c) == t,
        nack(t, c) == t,
        extend(t, c, now, lease) == t,
{
}

/// Crash recovery: once a dead agent's lease runs out, the next claim
/// hands the task to someone else, counting the extra attempt.
pub proof fn expired_lease_is_reclaimable(t: Task, dead: nat, live: nat, now: nat, lease: nat, later: nat)
    requires
        t.status == Status::Ready,
        later >= now + lease,
    ensures
        claim(expire(claim(t, dead, now, lease), later), live, later, lease).owner == live,
        claim(expire(claim(t, dead, now, lease), later), live, later, lease).attempts == t.attempts + 2,
{
}

/// Done is final: nothing re-runs a completed task.
pub proof fn done_is_final(t: Task, c: nat, now: nat, lease: nat)
    requires
        t.status == Status::Done,
    ensures
        expire(t, now) == t,
        claim(t, c, now, lease) == t,
        ack(t, c) == t,
        nack(t, c) == t,
        extend(t, c, now, lease) == t,
{
}

/// Zero-lag NACK: a released task is claimable immediately by anyone.
pub proof fn nack_is_immediately_claimable(t: Task, a: nat, b: nat, now: nat, lease: nat)
    requires
        t.status == Status::Leased,
        t.owner == a,
    ensures
        claim(nack(t, a), b, now, lease).status == Status::Leased,
        claim(nack(t, a), b, now, lease).owner == b,
{
}

} // verus!
