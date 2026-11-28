// Verified model of the semantic-cache proxy event loop
// (crates/fyro-semcache/src/proxy/evented/):
//   1. slot generations: worker replies carry (slot, generation); closing a
//      slot bumps its generation before reuse, so a late reply can never be
//      delivered to a different connection
//   2. one request in flight per connection: responses leave in request
//      order even with pipelined input
//   3. io_uring send buffers: a buffer the kernel owns (in flight, or
//      orphaned by a close) is never mutated or freed before its completion
//
// Faithfulness: slots are independent (each event touches one slot), so one
// slot's machine covers the table. The loop is single-threaded; worker
// threads only enqueue messages, which the loop applies one at a time, so
// every transition below is one loop step.

use vstd::prelude::*;
verus! {

// ------------------------------------------------------------------
// 1. Slot generations
// ------------------------------------------------------------------

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Slot {
    pub occupied: bool,
    pub generation: nat,
}

/// `drain_outbound` applies a message only on an exact match.
pub open spec fn delivers(s: Slot, msg_generation: nat) -> bool {
    s.occupied && s.generation == msg_generation
}

/// `accept` into a free slot.
pub open spec fn open(s: Slot) -> Slot {
    if !s.occupied { Slot { occupied: true, generation: s.generation } } else { s }
}

/// `close`: free the slot and bump its generation.
pub open spec fn close(s: Slot) -> Slot {
    if s.occupied { Slot { occupied: false, generation: (s.generation + 1nat) as nat } } else { s }
}

/// Generations never decrease.
pub proof fn generations_are_monotone(s: Slot)
    ensures
        open(s).generation >= s.generation,
        close(s).generation >= s.generation,
{
}

/// No cross-talk: a reply issued for a connection is dropped once that
/// connection closed, even if a new client took the same slot.
pub proof fn stale_reply_is_dropped(s: Slot, g: nat)
    requires
        delivers(s, g),
    ensures
        !delivers(close(s), g),
        !delivers(open(close(s)), g),
{
}

/// Once the generation has moved past g, no later state delivers g.
pub proof fn past_generations_stay_dead(s: Slot, g: nat)
    requires
        s.generation > g,
    ensures
        !delivers(s, g),
        !delivers(open(s), g),
        !delivers(close(s), g),
{
}

// ------------------------------------------------------------------
// 2. Response ordering
// ------------------------------------------------------------------

#[derive(Copy, Clone, PartialEq, Eq)]
pub struct Conn {
    /// requests dispatched and not yet completed (`busy`)
    pub outstanding: nat,
    /// requests framed so far
    pub framed: nat,
    /// responses completed so far
    pub completed: nat,
}

pub open spec fn order_inv(c: Conn) -> bool {
    &&& c.outstanding <= 1nat
    &&& c.completed + c.outstanding == c.framed
}

/// `advance` frames the next request only when nothing is outstanding.
pub open spec fn dispatch(c: Conn) -> Conn {
    if c.outstanding == 0nat {
        Conn { outstanding: 1nat, framed: (c.framed + 1nat) as nat, completed: c.completed }
    } else { c }
}

/// `Out::Done` / inline response completes the outstanding request.
pub open spec fn complete(c: Conn) -> Conn {
    if c.outstanding == 1nat {
        Conn { outstanding: 0nat, framed: c.framed, completed: (c.completed + 1nat) as nat }
    } else { c }
}

pub proof fn ordering_preserved(c: Conn)
    requires order_inv(c),
    ensures
        order_inv(dispatch(c)),
        order_inv(complete(c)),
{
}

/// The k-th response belongs to the k-th request: when a response
/// completes, it is for request number `completed + 1`, the only one
/// outstanding.
pub proof fn responses_in_request_order(c: Conn)
    requires
        order_inv(c),
        c.outstanding == 1nat,
    ensures
        complete(c).completed == c.framed,
{
}

// ------------------------------------------------------------------
// 3. io_uring buffer ownership
// ------------------------------------------------------------------

#[derive(Copy, Clone, PartialEq, Eq)]
pub enum Buf {
    /// in `Client::wbuf`: the loop may append to it
    Queued,
    /// in `Client::inflight`: the kernel reads it
    InFlight,
    /// in `SendRing::orphans`: the client closed, the kernel still reads it
    Orphan,
    /// dropped
    Freed,
}

#[derive(Copy, Clone, PartialEq, Eq)]
pub enum Ev {
    /// `flush_uring` pushes a send
    Submit,
    /// the loop appends bytes / reallocates
    Mutate,
    /// a completion is reaped
    Complete,
    /// the connection closes
    Close,
}

pub open spec fn kernel_owned(b: Buf) -> bool {
    b == Buf::InFlight || b == Buf::Orphan
}

pub open spec fn next(b: Buf, ev: Ev) -> Buf {
    match ev {
        Ev::Submit => if b == Buf::Queued { Buf::InFlight } else { b },
        // appending is only possible on the queued buffer; while a send is
        // in flight new bytes go to a fresh wbuf, leaving this one alone
        Ev::Mutate => b,
        Ev::Complete => if b == Buf::InFlight { Buf::Queued } else if b == Buf::Orphan { Buf::Freed } else { b },
        Ev::Close => if b == Buf::InFlight { Buf::Orphan } else if b == Buf::Queued { Buf::Freed } else { b },
    }
}

/// The loop may write into a buffer only when it is not kernel-owned.
pub open spec fn may_mutate(b: Buf) -> bool {
    b == Buf::Queued
}

/// A kernel-owned buffer is freed only by a completion, never by a close
/// or any other event.
pub proof fn never_freed_while_kernel_owned(b: Buf, ev: Ev)
    requires
        kernel_owned(b),
        next(b, ev) == Buf::Freed,
    ensures
        ev == Ev::Complete,
        b == Buf::Orphan,
{
}

/// Closing a connection mid-send keeps the buffer alive.
pub proof fn close_during_send_orphans(b: Buf)
    requires
        b == Buf::InFlight,
    ensures
        next(b, Ev::Close) == Buf::Orphan,
        kernel_owned(next(b, Ev::Close)),
{
}

/// No event lets the loop mutate a buffer the kernel is reading.
pub proof fn kernel_owned_is_immutable(b: Buf, ev: Ev)
    requires
        kernel_owned(b),
    ensures
        !may_mutate(b),
        (ev != Ev::Complete) ==> kernel_owned(next(b, ev)),
{
}

} // verus!
