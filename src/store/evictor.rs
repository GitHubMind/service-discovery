use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{interval, Duration};
use crate::store::kv::KvStore;
use crate::store::lease::LeaseManager;


pub fn start_evictor(
    kv: Arc<RwLock<KvStore>>,
    lease: Arc<RwLock<LeaseManager>>,
) {
    //开启一个守护线程，然后去剔除那些过期的 lease
    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(1));
        loop{
            ticker.tick().await;

            let expired = lease.read().await.expired_ids();

            for id in expired{
                // ARC 自动解引用到 RwLock
                let mut kv_guard = kv.write().await;
                let mut lease_guard = lease.write().await;
                lease_guard.revoke(id, &mut kv_guard).await;

            }

        }
    });

}