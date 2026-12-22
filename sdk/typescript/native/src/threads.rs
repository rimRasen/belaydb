//! Threads of our own for engine calls (DECISIONS D172, D173).

use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use belaydb_core::{Engine, EngineError, Lease};

type Job = Box<dyn FnOnce() + Send>;

/// Runs jobs on a fixed number of threads, which end when it is dropped and
/// the queued jobs are done.
pub(crate) struct Pool {
    jobs: Sender<Job>,
    threads: Vec<JoinHandle<()>>,
}

impl Pool {
    pub(crate) fn new(size: usize) -> std::io::Result<Self> {
        let (jobs, inbox) = channel::<Job>();
        let inbox = Arc::new(Mutex::new(inbox));
        let mut threads = Vec::with_capacity(size);
        for _ in 0..size {
            let inbox = Arc::clone(&inbox);
            let thread = std::thread::Builder::new().name("belaydb".into());
            threads.push(thread.spawn(move || {
                // One thread waits in `recv`, the others for the lock.
                while let Some(job) = next(&inbox) {
                    job();
                }
            })?);
        }
        Ok(Self { jobs, threads })
    }

    /// Finish the queued jobs and wait for the threads to end.
    pub(crate) fn join(self) {
        drop(self.jobs);
        for thread in self.threads {
            let _ = thread.join(); // a panicked job has ended its thread
        }
    }

    pub(crate) fn run(&self, job: impl FnOnce() + Send + 'static) {
        // The threads end only after this sender is gone.
        let _ = self.jobs.send(Box::new(job));
    }
}

fn next(inbox: &Mutex<Receiver<Job>>) -> Option<Job> {
    inbox
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .recv()
        .ok()
}

/// A lease that is being renewed, and whether that has failed for good.
#[derive(Clone)]
pub(crate) struct Kept {
    pub(crate) lease: Lease,
    pub(crate) lost: Arc<std::sync::atomic::AtomicBool>,
}

/// Renews the leases of the runs that execute here, three times per lease
/// duration. A thread, not a JavaScript timer: those don't fire while a step
/// computes.
pub(crate) struct Keeper {
    kept: KeptList,
    /// Dropping it ends the thread.
    stop: Sender<()>,
    thread: JoinHandle<()>,
}

impl Keeper {
    pub(crate) fn new(engine: Engine, lease: Duration) -> std::io::Result<Self> {
        let kept = KeptList::default();
        let (stop, stopped) = channel();
        let list = kept.clone();
        let thread = std::thread::Builder::new()
            .name("belaydb-leases".into())
            .spawn(move || {
                while stopped.recv_timeout(lease / 3) == Err(RecvTimeoutError::Timeout) {
                    for kept in list.with(|list| list.clone()) {
                        // Other errors may pass before the lease runs out.
                        if let Err(EngineError::LeaseLost { .. } | EngineError::NotFound(_)) =
                            engine.renew(&kept.lease)
                        {
                            kept.lost.store(true, std::sync::atomic::Ordering::SeqCst);
                            list.remove(&kept);
                        }
                    }
                }
            })?;
        Ok(Self { kept, stop, thread })
    }

    pub(crate) fn join(self) {
        drop(self.stop);
        let _ = self.thread.join();
    }

    pub(crate) fn list(&self) -> KeptList {
        self.kept.clone()
    }
}

/// The leases to renew.
#[derive(Clone, Default)]
pub(crate) struct KeptList(Arc<Mutex<Vec<Kept>>>);

impl KeptList {
    fn with<R>(&self, f: impl FnOnce(&mut Vec<Kept>) -> R) -> R {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub(crate) fn add(&self, kept: Kept) {
        self.with(|list| list.push(kept));
    }

    pub(crate) fn remove(&self, kept: &Kept) {
        self.with(|list| list.retain(|k| !Arc::ptr_eq(&k.lost, &kept.lost)));
    }
}
