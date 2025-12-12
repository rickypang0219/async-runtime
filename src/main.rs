use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::thread;
use std::time::Duration;

static VTABLE: RawWakerVTable = RawWakerVTable::new(clone_waker, wake, wake_by_ref, drop_waker);

struct CountDown {
    remaining: usize,
}

// Task holds the future and the sender to re-queue itself.
struct Task {
    future: Mutex<Option<Pin<Box<dyn Future<Output = ()> + Send + 'static>>>>,
    task_sender: SyncSender<Arc<Task>>,
}

impl Task {
    fn enqueue(self: &Arc<Self>) {
        self.task_sender
            .send(self.clone())
            .expect("Too many tasks queued");
    }
}

unsafe fn clone_waker(ptr: *const ()) -> RawWaker {
    let task = unsafe { Arc::from_raw(ptr as *const Task) };
    let cloned = task.clone();
    std::mem::forget(task); // Incremented ref count for `cloned`
    RawWaker::new(Arc::into_raw(cloned) as *const (), &VTABLE)
}

unsafe fn wake(ptr: *const ()) {
    let task = unsafe { Arc::from_raw(ptr as *const Task) };
    // Wake needs to schedule the task.
    task.enqueue();
    // Arc is consumed here, which is correct for `wake` (takes ownership)
}

unsafe fn wake_by_ref(ptr: *const ()) {
    let task = unsafe { Arc::from_raw(ptr as *const Task) };
    task.enqueue();
    std::mem::forget(task); // We don't want to drop the Arc, as we only borrowed it
}

unsafe fn drop_waker(ptr: *const ()) {
    let _ = unsafe { Arc::from_raw(ptr as *const Task) };
    // Decrement ref count
}

fn create_waker(task: Arc<Task>) -> Waker {
    let raw = RawWaker::new(Arc::into_raw(task) as *const (), &VTABLE);
    unsafe { Waker::from_raw(raw) }
}

impl CountDown {
    fn new(count: usize) -> Self {
        CountDown { remaining: count }
    }
}

impl Future for CountDown {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        println!("CountDown: {}", self.remaining);
        if self.remaining == 0 {
            Poll::Ready(())
        } else {
            self.remaining -= 1;
            let waker = cx.waker().clone();
            // Simulate some IO or timer
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(500));
                waker.wake();
            });
            Poll::Pending
        }
    }
}

struct Executor {
    ready_queue: Receiver<Arc<Task>>,
}

struct Spawner {
    task_sender: SyncSender<Arc<Task>>,
}

impl Spawner {
    fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        let future = Box::pin(future);
        let task = Arc::new(Task {
            future: Mutex::new(Some(future)),
            task_sender: self.task_sender.clone(),
        });
        self.task_sender.send(task).expect("Queue full");
    }
}

impl Executor {
    fn run(&self) {
        while let Ok(task) = self.ready_queue.recv() {
            let mut future_slot = task.future.lock().unwrap();
            if let Some(mut future) = future_slot.take() {
                let waker = create_waker(task.clone());
                let mut context = Context::from_waker(&waker);

                if future.as_mut().poll(&mut context).is_pending() {
                    *future_slot = Some(future);
                }
            }
        }
    }
}

fn new_executor_and_spawner() -> (Executor, Spawner) {
    const MAX_QUEUED_TASKS: usize = 10_000;
    let (task_sender, ready_queue) = sync_channel(MAX_QUEUED_TASKS);
    (Executor { ready_queue }, Spawner { task_sender })
}

fn main() {
    let (executor, spawner) = new_executor_and_spawner();

    spawner.spawn(CountDown::new(3));
    spawner.spawn(async {
        println!("Another task running!");
    });

    // Drop spawner so executor knows when to stop (when all senders are dropped)
    drop(spawner);

    executor.run();
}
