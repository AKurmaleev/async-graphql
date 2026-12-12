#![cfg(all(feature = "dataloader", feature = "tokio"))]

use std::{
    collections::HashMap,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

use async_graphql::{
    dataloader::{DataLoader, Loader},
    runtime::TokioTimer,
};
use futures_util::{
    FutureExt,
    future::BoxFuture,
    task::{FutureObj, Spawn, SpawnError},
};
use tokio::sync::Notify;

struct IdentityLoader;

#[cfg_attr(feature = "boxed-trait", async_trait::async_trait)]
impl Loader<i32> for IdentityLoader {
    type Value = i32;
    type Error = String;

    async fn load(&self, keys: &[i32]) -> Result<HashMap<i32, i32>, String> {
        Ok(keys.iter().map(|&key| (key, key)).collect())
    }
}

struct SpawnState {
    attempts: AtomicUsize,
    reject_at: usize,
    entered: Notify,
    release: Mutex<Option<mpsc::Receiver<()>>>,
    hold: bool,
    queued: Mutex<Vec<BoxFuture<'static, ()>>>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl SpawnState {
    fn new(reject_at: usize, hold: bool, block: bool) -> (Arc<Self>, mpsc::Sender<()>) {
        let (release, receiver) = mpsc::channel();
        (
            Arc::new(Self {
                attempts: AtomicUsize::new(0),
                reject_at,
                entered: Notify::new(),
                release: Mutex::new(block.then_some(receiver)),
                hold,
                queued: Mutex::new(Vec::new()),
                tasks: Mutex::new(Vec::new()),
            }),
            release,
        )
    }

    fn submit(&self, future: BoxFuture<'static, ()>) -> bool {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == self.reject_at {
            self.entered.notify_one();
            if let Some(release) = self.release.lock().unwrap().take() {
                release
                    .recv_timeout(Duration::from_secs(5))
                    .expect("test must release the rejected spawn");
            }
            return false;
        }
        if self.hold {
            self.queued.lock().unwrap().push(future);
        } else {
            self.tasks.lock().unwrap().push(tokio::spawn(future));
        }
        true
    }

    fn run_accepted(&self) {
        let queued = std::mem::take(&mut *self.queued.lock().unwrap());
        for future in queued {
            self.tasks.lock().unwrap().push(tokio::spawn(future));
        }
    }
}

struct RejectSelected(Arc<SpawnState>);

impl Spawn for RejectSelected {
    fn spawn_obj(&self, future: FutureObj<'static, ()>) -> Result<(), SpawnError> {
        if self.0.submit(Box::pin(future)) {
            Ok(())
        } else {
            Err(SpawnError::shutdown())
        }
    }
}

fn make_loader(state: Arc<SpawnState>, batch_size: usize) -> DataLoader<IdentityLoader> {
    DataLoader::new(IdentityLoader, RejectSelected(state), TokioTimer::default())
        .max_batch_size(batch_size)
}

fn reject_once_loader(batch_size: usize) -> (DataLoader<IdentityLoader>, Arc<SpawnState>) {
    let (state, _) = SpawnState::new(0, false, false);
    (make_loader(state.clone(), batch_size), state)
}

async fn join_tasks(state: &SpawnState) {
    let tasks = std::mem::take(&mut *state.tasks.lock().unwrap());
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("accepted task must finish")
            .unwrap();
    }
}

#[tokio::test]
async fn rejected_delayed_batch_allows_same_loader_and_key_to_retry() {
    let (loader, state) = reject_once_loader(100);
    // This deliberate task-boundary catch tests the loader's documented post-unwind
    // state.
    assert!(
        AssertUnwindSafe(loader.load_one(7))
            .catch_unwind()
            .await
            .is_err()
    );
    let value = tokio::time::timeout(Duration::from_secs(2), loader.load_one(7))
        .await
        .expect("rejected delayed batch must not strand subsequent loads")
        .unwrap();
    assert_eq!(value, Some(7));
    assert_eq!(state.attempts.load(Ordering::SeqCst), 2);
    join_tasks(&state).await;
}

#[tokio::test]
async fn panicking_spawner_also_allows_same_loader_to_retry() {
    struct PanickingSpawner(Arc<SpawnState>);
    impl Spawn for PanickingSpawner {
        fn spawn_obj(&self, future: FutureObj<'static, ()>) -> Result<(), SpawnError> {
            assert!(
                self.0.submit(Box::pin(future)),
                "test spawner panics on rejection"
            );
            Ok(())
        }
    }
    let (state, _) = SpawnState::new(0, false, false);
    let loader = DataLoader::new(
        IdentityLoader,
        PanickingSpawner(state.clone()),
        TokioTimer::default(),
    );
    // The same boundary supports callback panics as well as a returned SpawnError.
    let first = AssertUnwindSafe(loader.load_one(7)).catch_unwind().await;
    let retry = tokio::time::timeout(Duration::from_secs(2), loader.load_one(7)).await;
    join_tasks(&state).await;
    assert!(first.is_err());
    assert_eq!(
        retry
            .expect("a panicking spawner must leave a retryable batch")
            .unwrap(),
        Some(7)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_delayed_batch_wakes_every_queued_waiter() {
    let (state, release) = SpawnState::new(0, false, true);
    let loader = Arc::new(make_loader(state.clone(), 100));
    let first_loader = loader.clone();
    // Scheduling deliberately blocks at the external spawner boundary so the
    // second caller can join the same batch before the first spawn is rejected.
    let first = tokio::spawn(async move {
        AssertUnwindSafe(first_loader.load_one(7))
            .catch_unwind()
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), state.entered.notified())
        .await
        .unwrap();
    let queued = loader.load_one(8);
    futures_util::pin_mut!(queued);
    let queued_before_rejection = futures_util::poll!(&mut queued).is_pending();
    release.send(()).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), first)
        .await
        .unwrap()
        .unwrap();
    let queued = tokio::time::timeout(
        Duration::from_secs(2),
        AssertUnwindSafe(&mut queued).catch_unwind(),
    )
    .await;
    let retry = tokio::time::timeout(Duration::from_secs(2), loader.load_one(7)).await;
    join_tasks(&state).await;
    assert!(queued_before_rejection);
    assert!(first.is_err());
    assert!(
        queued
            .expect("rejection must wake the other queued caller")
            .is_err()
    );
    assert_eq!(retry.expect("the loader must recover").unwrap(), Some(7));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_old_delay_preserves_accepted_detached_and_new_batches() {
    let (state, release) = SpawnState::new(0, true, true);
    let loader = Arc::new(make_loader(state.clone(), 2));
    let first_loader = loader.clone();
    let first = tokio::spawn(async move {
        AssertUnwindSafe(first_loader.load_one(7))
            .catch_unwind()
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), state.entered.notified())
        .await
        .unwrap();
    let detached = loader.load_one(8);
    futures_util::pin_mut!(detached);
    let detached_pending = futures_util::poll!(&mut detached).is_pending();
    let newer = loader.load_one(9);
    futures_util::pin_mut!(newer);
    let newer_pending = futures_util::poll!(&mut newer).is_pending();
    release.send(()).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(2), first)
        .await
        .unwrap()
        .unwrap();
    state.run_accepted();
    let detached = tokio::time::timeout(Duration::from_secs(2), &mut detached).await;
    let newer = tokio::time::timeout(Duration::from_secs(2), &mut newer).await;
    join_tasks(&state).await;
    assert!(detached_pending && newer_pending);
    assert!(first.is_err());
    assert_eq!(
        detached
            .expect("accepted detached batch must survive")
            .unwrap(),
        Some(8)
    );
    assert_eq!(
        newer.expect("accepted newer batch must survive").unwrap(),
        Some(9)
    );
    assert_eq!(state.attempts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn rejected_immediate_batch_wakes_waiter_and_allows_retry() {
    let (state, _) = SpawnState::new(1, true, false);
    let loader = make_loader(state.clone(), 2);
    let queued = loader.load_one(7);
    futures_util::pin_mut!(queued);
    let queued_pending = futures_util::poll!(&mut queued).is_pending();
    let immediate = AssertUnwindSafe(loader.load_one(8)).catch_unwind().await;
    let queued = tokio::time::timeout(
        Duration::from_secs(2),
        AssertUnwindSafe(&mut queued).catch_unwind(),
    )
    .await;
    let retry = loader.load_one(7);
    futures_util::pin_mut!(retry);
    let retry_pending = futures_util::poll!(&mut retry).is_pending();
    state.run_accepted();
    let retry = tokio::time::timeout(Duration::from_secs(2), &mut retry).await;
    join_tasks(&state).await;
    assert!(queued_pending && retry_pending);
    assert!(immediate.is_err());
    assert!(
        queued
            .expect("immediate rejection must wake the existing waiter")
            .is_err()
    );
    assert_eq!(
        retry
            .expect("the rejected immediate batch must be retryable")
            .unwrap(),
        Some(7)
    );
}

#[tokio::test]
async fn cancelling_accepted_unpolled_delay_wakes_waiter_and_allows_retry() {
    let (state, _) = SpawnState::new(usize::MAX, true, false);
    let loader = make_loader(state.clone(), 100);
    let queued = loader.load_one(7);
    futures_util::pin_mut!(queued);
    let queued_pending = futures_util::poll!(&mut queued).is_pending();
    let cancelled = std::mem::take(&mut *state.queued.lock().unwrap());
    drop(cancelled);
    let queued = tokio::time::timeout(
        Duration::from_secs(2),
        AssertUnwindSafe(&mut queued).catch_unwind(),
    )
    .await;
    let retry = loader.load_one(7);
    futures_util::pin_mut!(retry);
    let retry_pending = futures_util::poll!(&mut retry).is_pending();
    state.run_accepted();
    let retry = tokio::time::timeout(Duration::from_secs(2), &mut retry).await;
    join_tasks(&state).await;
    assert!(queued_pending && retry_pending);
    assert!(
        queued
            .expect("task cancellation must wake the queued caller")
            .is_err()
    );
    assert_eq!(
        retry
            .expect("the cancelled batch must be retryable")
            .unwrap(),
        Some(7)
    );
}
