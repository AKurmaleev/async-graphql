#![cfg(all(feature = "dataloader", feature = "tokio"))]

use std::{
    collections::HashMap,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}},
    time::Duration,
};

use async_graphql::dataloader::{DataLoader, Loader};
use futures_util::{FutureExt, task::{FutureObj, Spawn, SpawnError}};
use async_graphql::runtime::TokioTimer;

struct IdentityLoader;

#[cfg_attr(feature = "boxed-trait", async_trait::async_trait)]
impl Loader<i32> for IdentityLoader {
    type Value = i32;
    type Error = String;

    async fn load(&self, keys: &[i32]) -> Result<HashMap<i32, i32>, String> {
        Ok(keys.iter().map(|&key| (key, key)).collect())
    }
}

#[derive(Default)]
struct SpawnState {
    attempts: AtomicUsize,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

struct RejectOnce(Arc<SpawnState>);

impl Spawn for RejectOnce {
    fn spawn_obj(&self, future: FutureObj<'static, ()>) -> Result<(), SpawnError> {
        if self.0.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(SpawnError::shutdown());
        }
        self.0.tasks.lock().unwrap().push(tokio::spawn(future));
        Ok(())
    }
}

fn reject_once_loader(batch_size: usize) -> (DataLoader<IdentityLoader>, Arc<SpawnState>) {
    let state = Arc::new(SpawnState::default());
    let loader = DataLoader::new(IdentityLoader, RejectOnce(state.clone()), TokioTimer::default())
        .max_batch_size(batch_size);
    (loader, state)
}

async fn join_tasks(state: &SpawnState) {
    let tasks = std::mem::take(&mut *state.tasks.lock().unwrap());
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(2), task)
            .await.expect("accepted task must finish").unwrap();
    }
}

#[tokio::test]
async fn rejected_delayed_batch_allows_same_loader_and_key_to_retry() {
    let (loader, state) = reject_once_loader(100);
    // This deliberate task-boundary catch tests the loader's documented post-unwind state.
    assert!(AssertUnwindSafe(loader.load_one(7)).catch_unwind().await.is_err());
    let value = tokio::time::timeout(Duration::from_secs(2), loader.load_one(7))
        .await.expect("rejected delayed batch must not strand subsequent loads").unwrap();
    assert_eq!(value, Some(7));
    assert_eq!(state.attempts.load(Ordering::SeqCst), 2);
    join_tasks(&state).await;
}
