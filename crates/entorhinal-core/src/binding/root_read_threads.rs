use std::{
    io,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{mpsc, Mutex, MutexGuard, PoisonError},
    thread::{self, ThreadId},
    time::Duration,
};

const MAX_IDLE: usize = 4;
const IDLE_TIMEOUT: Duration = Duration::from_secs(10);

type Job = Box<dyn FnOnce() + Send>;

pub(super) static THREADS: RootReadThreads = RootReadThreads::new();

struct IdleWorker {
    id: ThreadId,
    inbox: mpsc::Sender<Job>,
}

pub(super) struct RootReadThreads {
    idle: Mutex<Vec<IdleWorker>>,
    #[cfg(test)]
    parked: std::sync::Condvar,
}

impl RootReadThreads {
    const fn new() -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
            #[cfg(test)]
            parked: std::sync::Condvar::new(),
        }
    }

    fn idle(&self) -> MutexGuard<'_, Vec<IdleWorker>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn start(&'static self, work: impl FnOnce() + Send + 'static) -> io::Result<()> {
        let mut idle = self.idle();
        let job = if let Some(worker) = idle.pop() {
            match worker.inbox.send(Box::new(work)) {
                Ok(()) => return Ok(()),
                Err(mpsc::SendError(job)) => job,
            }
        } else {
            Box::new(work)
        };
        drop(idle);
        // A filesystem call can wait indefinitely. Never queue work behind
        // another job: if no worker is idle, give the job its own thread.
        thread::Builder::new()
            .name("root-read".into())
            .spawn(move || self.run(job))?;
        Ok(())
    }

    fn run(&self, mut job: Job) {
        let id = thread::current().id();
        let (sender, receiver) = mpsc::channel();
        loop {
            // Unwinding drops the job's RootReadWorker and releases its path.
            // The thread can then serve another job, including for that path.
            let _ = catch_unwind(AssertUnwindSafe(job));
            {
                let mut idle = self.idle();
                if idle.len() == MAX_IDLE {
                    return;
                }
                idle.push(IdleWorker {
                    id,
                    inbox: sender.clone(),
                });
                #[cfg(test)]
                self.parked.notify_all();
            }
            job = match receiver.recv_timeout(IDLE_TIMEOUT) {
                Ok(job) => job,
                Err(_) => {
                    let mut idle = self.idle();
                    if let Some(slot) = idle.iter().position(|worker| worker.id == id) {
                        idle.remove(slot);
                        return;
                    }
                    // A submitter won the race with timeout. It sent the job
                    // under this lock, so the mailbox already has the job.
                    receiver.try_recv().expect("job sent before removing slot")
                }
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_read_threads_reuse_an_idle_worker_after_a_panic() {
        static POOL: RootReadThreads = RootReadThreads::new();
        let (started, worker) = mpsc::channel();
        POOL.start(move || {
            started.send(thread::current().id()).unwrap();
            panic!("folder probe panicked");
        })
        .unwrap();
        let first = worker.recv().unwrap();
        let idle = POOL
            .parked
            .wait_while(POOL.idle(), |idle| idle.is_empty())
            .unwrap();
        assert_eq!(idle[0].id, first);
        drop(idle);

        let (started, worker) = mpsc::channel();
        POOL.start(move || started.send(thread::current().id()).unwrap())
            .unwrap();
        assert_eq!(worker.recv().unwrap(), first);
    }
}
