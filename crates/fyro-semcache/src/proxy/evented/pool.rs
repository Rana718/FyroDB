//! Bounded worker pool running blocking upstream HTTP/embed calls off the event loop.

use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};

pub type Job = Box<dyn FnOnce() + Send + 'static>;

pub struct UpstreamPool {
   tx: Mutex<Sender<Job>>,
   queued: Arc<AtomicUsize>,
   max_backlog: usize,
}

impl UpstreamPool {
   pub fn new(workers: usize) -> std::io::Result<Self> {
      let workers = workers.max(1);
      let (tx, rx) = mpsc::channel::<Job>();
      let rx = Arc::new(Mutex::new(rx));
      let queued = Arc::new(AtomicUsize::new(0));
      for i in 0..workers {
         let (rx, queued) = (Arc::clone(&rx), Arc::clone(&queued));
         std::thread::Builder::new()
            .name(format!("fyrodb-semcache-up{i}"))
            .stack_size(512 * 1024)
            .spawn(move || worker(&rx, &queued))?;
      }
      Ok(Self {
         tx: Mutex::new(tx),
         queued,
         max_backlog: workers.saturating_mul(16).max(64),
      })
   }

   /// False when the queue is saturated or every worker has exited.
   pub fn submit(&self, job: Job) -> bool {
      if self.queued.load(Ordering::Relaxed) >= self.max_backlog {
         return false;
      }
      self.queued.fetch_add(1, Ordering::Relaxed);
      let ok = self.tx.lock().send(job).is_ok();
      if !ok {
         self.queued.fetch_sub(1, Ordering::Relaxed);
      }
      ok
   }
}

fn worker(rx: &Mutex<Receiver<Job>>, queued: &AtomicUsize) {
   loop {
      let job = {
         let guard = rx.lock();
         guard.recv()
      };
      let Ok(job) = job else { return };
      // A panicking job must not take the worker down; its sink's Drop
      // aborts the client connection.
      let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
      queued.fetch_sub(1, Ordering::Relaxed);
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn runs_jobs_and_survives_panics() {
      let pool = UpstreamPool::new(2).unwrap();
      let (tx, rx) = mpsc::channel();
      pool.submit(Box::new(|| panic!("boom")));
      for i in 0..4 {
         let tx = tx.clone();
         pool.submit(Box::new(move || tx.send(i).unwrap()));
      }
      let mut got: Vec<i32> = (0..4).map(|_| rx.recv().unwrap()).collect();
      got.sort();
      assert_eq!(got, vec![0, 1, 2, 3]);
   }
}
