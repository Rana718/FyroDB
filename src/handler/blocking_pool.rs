//! Threads for commands that wait on the network (remote embeddings), so they
//! occupy neither a RESP worker nor a CPU-sized pool thread.

use parking_lot::{Condvar, Mutex};
use std::collections::VecDeque;
use std::time::Duration;

type Job = Box<dyn FnOnce() + Send>;

const MAX_THREADS: usize = 64;
const IDLE: Duration = Duration::from_secs(30);

#[derive(Default)]
struct State {
   jobs: VecDeque<Job>,
   threads: usize,
   idle: usize,
}

static STATE: Mutex<State> = Mutex::new(State {
   jobs: VecDeque::new(),
   threads: 0,
   idle: 0,
});
static WAKE: Condvar = Condvar::new();

pub fn spawn(job: impl FnOnce() + Send + 'static) {
   let mut state = STATE.lock();
   state.jobs.push_back(Box::new(job));
   if state.idle >= state.jobs.len() || state.threads >= MAX_THREADS {
      WAKE.notify_one();
      return;
   }
   state.threads += 1;
   drop(state);
   let started = std::thread::Builder::new()
      .name("fyrodb-blocking".into())
      .stack_size(512 * 1024)
      .spawn(run);
   if started.is_err() {
      // Dropping the queued jobs' reply guards answers their clients.
      let mut state = STATE.lock();
      state.threads -= 1;
      if state.threads == 0 {
         let orphans = std::mem::take(&mut state.jobs);
         drop(state);
         drop(orphans);
      }
   }
}

fn run() {
   loop {
      let job = {
         let mut state = STATE.lock();
         loop {
            if let Some(job) = state.jobs.pop_front() {
               break job;
            }
            state.idle += 1;
            let timed_out = WAKE.wait_for(&mut state, IDLE).timed_out();
            state.idle -= 1;
            if timed_out && state.jobs.is_empty() {
               state.threads -= 1;
               return;
            }
         }
      };
      // A panicking job answers its client through its reply guard.
      let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use std::sync::atomic::{AtomicUsize, Ordering};

   #[test]
   fn more_jobs_than_threads_all_run() {
      static DONE: AtomicUsize = AtomicUsize::new(0);
      for _ in 0..MAX_THREADS * 4 {
         spawn(|| {
            std::thread::sleep(Duration::from_millis(1));
            DONE.fetch_add(1, Ordering::Relaxed);
         });
      }
      let deadline = std::time::Instant::now() + Duration::from_secs(10);
      while DONE.load(Ordering::Relaxed) < MAX_THREADS * 4 {
         assert!(std::time::Instant::now() < deadline);
         std::thread::sleep(Duration::from_millis(5));
      }
      assert!(STATE.lock().threads <= MAX_THREADS);
   }
}
