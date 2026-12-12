#![cfg(feature = "dataloader")]

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_graphql::dataloader::{DataLoader, Loader};
use futures_util::{future::BoxFuture, poll};

struct ControlledLoader(bool);

#[cfg_attr(feature = "boxed-trait", async_trait::async_trait)]
impl Loader<i32> for ControlledLoader {
    type Value = i32;
    type Error = String;

    async fn load(&self, keys: &[i32]) -> Result<HashMap<i32, i32>, String> {
        if self.0 {
            Err("backend failure".into())
        } else {
            Ok(keys.iter().map(|&key| (key, key)).collect())
        }
    }
}

#[tokio::test]
async fn cancelled_receiver_does_not_prevent_other_batch_replies() {
    for fail in [false, true] {
        let tasks = Arc::new(Mutex::new(Vec::<BoxFuture<'static, ()>>::new()));
        let queue = tasks.clone();
        let loader = DataLoader::new(ControlledLoader(fail), move |task| {
            queue.lock().unwrap().push(task);
        })
        .delay(Duration::ZERO);
        let mut abandoned = Box::pin(loader.load_one(1));
        assert!(poll!(abandoned.as_mut()).is_pending());
        let mut live = Box::pin(loader.load_one(2));
        assert!(poll!(live.as_mut()).is_pending());
        drop(abandoned);
        let pending = std::mem::take(&mut *tasks.lock().unwrap());
        assert_eq!(pending.len(), 1);
        for task in pending {
            task.await;
        }
        let result = live.await;
        if fail {
            assert_eq!(result, Err("backend failure".into()));
        } else {
            assert_eq!(result, Ok(Some(2)));
        }
    }
}
