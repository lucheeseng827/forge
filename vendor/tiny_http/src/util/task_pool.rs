use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

/// Manages a collection of threads.
///
/// A new thread is created every time all the existing threads are full.
/// Any idle thread will automatically die after a few seconds.
pub struct TaskPool {
    sharing: Arc<Sharing>,
}

struct Sharing {
    // list of the tasks to be done by worker threads
    todo: Mutex<VecDeque<Box<dyn FnMut() + Send>>>,

    // condvar that will be notified whenever a task is added to `todo`
    condvar: Condvar,

    // number of total worker threads running
    active_tasks: AtomicUsize,

    // number of idle worker threads
    waiting_tasks: AtomicUsize,
}

/// Minimum number of active threads.
static MIN_THREADS: usize = 4;

struct Registration<'a> {
    nb: &'a AtomicUsize,
}

impl<'a> Registration<'a> {
    fn new(nb: &'a AtomicUsize) -> Registration<'a> {
        nb.fetch_add(1, Ordering::Release);
        Registration { nb }
    }
}

impl<'a> Drop for Registration<'a> {
    fn drop(&mut self) {
        self.nb.fetch_sub(1, Ordering::Release);
    }
}

impl TaskPool {
    pub fn new() -> TaskPool {
        let pool = TaskPool {
            sharing: Arc::new(Sharing {
                todo: Mutex::new(VecDeque::new()),
                condvar: Condvar::new(),
                active_tasks: AtomicUsize::new(0),
                waiting_tasks: AtomicUsize::new(0),
            }),
        };

        for _ in 0..MIN_THREADS {
            pool.add_thread(None)
        }

        pool
    }

    /// Executes a function in a thread.
    /// If no thread is available, spawns a new one.
    pub fn spawn(&self, code: Box<dyn FnMut() + Send>) {
        let mut queue = self.sharing.todo.lock().unwrap();
        self.dispatch(&mut queue, code);
    }

    /// [`TaskPool::spawn`] with `todo` already locked.
    fn dispatch(
        &self,
        queue: &mut VecDeque<Box<dyn FnMut() + Send>>,
        code: Box<dyn FnMut() + Send>,
    ) {
        // FORGE PATCH (#7): upstream queued the task whenever any thread was counted in
        // `waiting_tasks`. A notified thread stays counted until it runs again, so a second
        // connection accepted before that was queued for a thread already spoken for. A
        // task here is a whole connection, so it then waited for another client to hang up.
        // Queue it only if an idle thread is left over once every queued task has one.
        // `waiting_tasks` changes only under this lock, so the two counts agree.
        if self.sharing.waiting_tasks.load(Ordering::Acquire) <= queue.len() {
            self.add_thread(Some(code));
        } else {
            queue.push_back(code);
            self.sharing.condvar.notify_one();
        }
    }

    fn add_thread(&self, initial_fn: Option<Box<dyn FnMut() + Send>>) {
        let sharing = self.sharing.clone();

        // FORGE PATCH (#6): upstream used `thread::spawn`, which panics when the OS refuses
        // a thread. This runs on the accept thread, and every connection that is held
        // open pins a thread, so enough of them under a process or container limit took
        // the accept thread down, and a `panic = "abort"` build with it. On failure the
        // task, and with it the connection it would have served, is dropped instead.
        let spawned = thread::Builder::new().spawn(move || {
            let sharing = sharing;
            let _active_guard = Registration::new(&sharing.active_tasks);

            if let Some(mut f) = initial_fn {
                f();
            }

            loop {
                let mut task: Box<dyn FnMut() + Send> = {
                    let mut todo = sharing.todo.lock().unwrap();

                    let task;
                    loop {
                        if let Some(poped_task) = todo.pop_front() {
                            task = poped_task;
                            break;
                        }
                        let _waiting_guard = Registration::new(&sharing.waiting_tasks);

                        let received =
                            if sharing.active_tasks.load(Ordering::Acquire) <= MIN_THREADS {
                                todo = sharing.condvar.wait(todo).unwrap();
                                true
                            } else {
                                let (new_lock, waitres) = sharing
                                    .condvar
                                    .wait_timeout(todo, Duration::from_millis(5000))
                                    .unwrap();
                                todo = new_lock;
                                !waitres.timed_out()
                            };

                        if !received && todo.is_empty() {
                            return;
                        }
                    }

                    task
                };

                task();
            }
        });
        if let Err(e) = spawned {
            log::error!("Could not start a connection thread: {}", e);
        }
    }
}

impl Drop for TaskPool {
    fn drop(&mut self) {
        self.sharing
            .active_tasks
            .store(999_999_999, Ordering::Release);
        self.sharing.condvar.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Instant;

    fn wait_until(what: &str, cond: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {}", what);
            thread::sleep(Duration::from_millis(1));
        }
    }

    // A connection is a task that lasts as long as the client keeps it open, so a task
    // left waiting behind one is a client that gets no answer.
    #[test]
    fn a_task_is_never_left_behind_tasks_that_do_not_end() {
        let pool = TaskPool::new();
        let sharing = Arc::clone(&pool.sharing);
        wait_until("the first threads to be idle", || {
            sharing.waiting_tasks.load(Ordering::Acquire) == MIN_THREADS
        });

        let (started, starts) = mpsc::channel();
        let (release, held) = mpsc::channel::<()>();
        let held = Arc::new(Mutex::new(held));
        let tasks = MIN_THREADS * 3;
        {
            // Holding the lock stands in for a busy machine: every idle thread has been
            // notified, and none has run yet.
            let mut queue = pool.sharing.todo.lock().unwrap();
            for i in 0..tasks {
                let (started, held) = (started.clone(), Arc::clone(&held));
                pool.dispatch(
                    &mut queue,
                    Box::new(move || {
                        started.send(i).unwrap();
                        let _ = held.lock().unwrap().recv(); // until `release` is dropped
                    }),
                );
            }
        }
        let mut ran = Vec::new();
        while let Ok(i) = starts.recv_timeout(Duration::from_secs(5)) {
            ran.push(i);
            if ran.len() == tasks {
                break;
            }
        }
        drop(release);
        ran.sort_unstable();
        assert_eq!(ran, (0..tasks).collect::<Vec<_>>(), "every task must start");
    }

    #[test]
    fn idle_threads_are_reused_rather_than_added_to() {
        let pool = TaskPool::new();
        let sharing = Arc::clone(&pool.sharing);
        for _ in 0..200 {
            wait_until("an idle pool", || {
                sharing.waiting_tasks.load(Ordering::Acquire) == MIN_THREADS
            });
            let (done, finished) = mpsc::channel();
            pool.spawn(Box::new(move || done.send(()).unwrap()));
            finished.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        assert_eq!(sharing.active_tasks.load(Ordering::Acquire), MIN_THREADS);
    }
}
