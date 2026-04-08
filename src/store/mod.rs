pub mod kv;
pub mod lease;
pub mod evictor;

use std::sync::Arc;
use tokio::sync::RwLock;
use kv::KvStore;
use lease::LeaseManager;

#[derive(Clone)]
pub struct Store {
    pub kv: Arc<RwLock<KvStore>>,
    pub lease: Arc<RwLock<LeaseManager>>,
}
//统一一个出口
impl Store {
    pub fn new() -> Self {
        Self {
            kv: Arc::new(RwLock::new(KvStore::new())),
            lease:
            Arc::new(RwLock::new(LeaseManager::new())),
        }
    }
}