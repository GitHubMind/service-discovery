use std::collections::{HashMap, HashSet};
use tokio::time::Instant;
use crate::store::kv::{KvStore, LeaseID};

pub struct Lease {
    pub id: LeaseID,
    pub ttl: i64,
    pub expires_at: Instant,
    pub keys: HashSet<String>,
}

// 使用 map 来存储
pub struct LeaseManager {
    leases: HashMap<LeaseID, Lease>,
}

impl LeaseManager {
    // 新建/初始化/保证存活/取消/消除过期的履约(oom,轮训会有请求失败）
    pub fn new() -> Self {
        Self {
            leases: HashMap::new(),
        }
    }

    fn generate_id() -> LeaseID {
        use std::time::{SystemTime, UNIX_EPOCH};
        // 去系统的时间并且做纳秒
        let duration = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap();
        duration.as_nanos() as i64
    }

    pub fn grant(&mut self, ttl: i64) -> LeaseID {
        let id = Self::generate_id();
        let duration = std::time::Duration::from_secs(ttl as u64);
        let lease = Lease {
            id,
            ttl,
            expires_at: Instant::now() + duration,
            keys: HashSet::new(),
        };
        self.leases.insert(id, lease);
        id
    }

    pub fn keepalive(&mut self, id: LeaseID) -> bool {
        let lease = self.leases.get_mut(&id);
        match lease {
            Some(l) => {
                let duration = std::time::Duration::from_secs(l.ttl as u64);
                l.expires_at = Instant::now() + duration;
                true
            }
            None => false,
        }
    }

    //返回被删除的 key 列表，触发 kv 通知其他人这个东西已经被删除或者要下了
    pub async fn revoke(&mut self, id: LeaseID, store: &mut KvStore) -> Vec<String> {
        let lease = self.leases.remove(&id);
        match lease {
            Some(l) => {
                let mut revoked_keys = Vec::new();
                for key in &l.keys {
                    store.delete(key).await;
                    revoked_keys.push(key.clone());
                }
                revoked_keys
            }
            None => Vec::new(),
        }
    }

    pub fn get_ttl(&self, id: LeaseID) -> Option<i64> {
        let lease = self.leases.get(&id);
        match lease {
            Some(l) => Some(l.ttl),
            None => None,
        }
    }

    pub fn expired_ids(&self) -> Vec<LeaseID> {
        let now = Instant::now();
        let mut result = Vec::new();
        for (id, lease) in &self.leases {
            if lease.expires_at <= now {
                result.push(*id);
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_grant_creates_lease() {
        let mut mgr = LeaseManager::new();
        let id = mgr.grant(10);
        assert!(mgr.leases.contains_key(&id));
    }

    #[test]
    fn test_keepalive_returns_true_when_found() {
        // 成功续约案例
        let mut mgr = LeaseManager::new();
        let id = mgr.grant(10);
        assert!(mgr.keepalive(id));
    }

    #[test]
    fn test_keepalive_returns_false_when_not_found() {
        // 续约不存在的id
        let mut mgr = LeaseManager::new();
        assert!(!mgr.keepalive(999));
    }

    #[tokio::test]
    async fn test_revoke_removes_lease() {
        // 校验是否存在
        let mut mgr = LeaseManager::new();
        let mut store = KvStore::new();
        let id = mgr.grant(10);
        mgr.revoke(id, &mut store).await;
        assert!(!mgr.leases.contains_key(&id));
    }

    #[tokio::test]
    async fn test_revoke_deletes_keys_from_store() {
        // 撤销租约后，关联的 key 应从 KvStore 中删除
        let mut mgr = LeaseManager::new();
        let mut store = KvStore::new();
        let id = mgr.grant(10);
        store.put("my.rpc/001", "10.0.0.1:8080", Some(id)).await;
        mgr.leases.get_mut(&id).unwrap().keys.insert("my.rpc/001".to_string());
        mgr.revoke(id, &mut store).await;
        assert!(store.get("my.rpc/001").await.is_none());
    }

    #[test]
    fn test_expired_ids_returns_expired() {
        let mut mgr = LeaseManager::new();
        let id = mgr.grant(0); // ttl=0 立刻过期
        let expired = mgr.expired_ids();
        assert!(expired.contains(&id));
    }

    #[test]
    fn test_expired_ids_ignores_active() {
        let mut mgr = LeaseManager::new();
        let id = mgr.grant(100); // ttl=100 还没过期
        let expired = mgr.expired_ids();
        assert!(!expired.contains(&id));
    }
}
