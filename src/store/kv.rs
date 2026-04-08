
//直接使用标准库
use std::collections::BTreeMap;
// 和 golang 不一样的是 rust 自带广播方法
use tokio::sync::broadcast;
use serde::{Deserialize, Serialize};

pub type Revision = i64;
//续约id
pub type LeaseID = i64;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KeyValue {
    // ip 名字 order-seriver/001
    pub key: String,
    // 对应的 ip 地址
    pub value: String,
    // 租约本身
    pub lease_id: LeaseID,
    // 最后修改版本号
    pub mod_revision: Revision,
    // 创建的版本号
    pub create_revision: Revision,
}

// 序列化的时候，会变成大写
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum EventType {
    Put,
    Delete,
}

// 只要知道具体两节时间就可以了 动作和对应的值
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatchEvent {
    pub event_type: EventType,
    pub kv: KeyValue,
}

// 核心存储地方
pub struct KvStore {
    // 通用方案
    pub kvs: BTreeMap<String, KeyValue>,
    pub revision: Revision,
    pub event_tx: broadcast::Sender<WatchEvent>,
}

impl KvStore {
    pub fn new() -> Self {
        // rust channel 特性，cap为2^12，然后通过broadcast 的 watch去接收
        let (event_tx, _) = broadcast::channel(4096);
        Self {
            kvs: BTreeMap::new(),
            revision: 0,
            event_tx,
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<WatchEvent> {
        self.event_tx.subscribe()
    }

    //只返回 revision 在 watch get 到对应的版本号后的变化。
    pub async fn put(&mut self, key: &str, value: &str, lease_id: Option<LeaseID>) -> Revision {
        let existing = self.kvs.get(key);
        let create_revision = match existing {
            Some(kv) => kv.create_revision,
            None => self.revision + 1,
        };

        self.revision += 1;

        let kv = KeyValue {
            key: key.to_string(),
            value: value.to_string(),
            lease_id: lease_id.unwrap_or(0),
            mod_revision: self.revision,
            create_revision,
        };

        let _ = self.event_tx.send(WatchEvent {
            event_type: EventType::Put,
            kv: kv.clone(),
        });

        self.kvs.insert(key.to_string(), kv);
        self.revision
    }

    pub async fn get(&self, key: &str) -> Option<KeyValue> {
        let result = self.kvs.get(key);
        match result {
            Some(kv) => Some(kv.clone()),
            None => None,
        }
    }

    //匹配前缀树
    pub async fn range_prefix(&self, prefix: &str) -> Vec<KeyValue> {
        let mut result = Vec::new();
        for (k, v) in self.kvs.range(prefix.to_string()..) {
            if !k.starts_with(prefix) {
                break;
            }
            result.push(v.clone());
        }
        result
    }

    //Delete
    pub async fn delete(&mut self, key: &str) -> Option<Revision> {
        let removed = self.kvs.remove(key);
        match removed {
            Some(kv) => {
                self.revision += 1;
                let _ = self.event_tx.send(WatchEvent {
                    event_type: EventType::Delete,
                    kv: KeyValue {
                        mod_revision: self.revision,
                        ..kv
                    },
                });
                Some(self.revision)
            }
            None => None,
        }
    }
}

//TDD 先行
#[cfg(test)]
mod tests {
    //测试不用考虑性能，先导入进来
    use super::*;

    //ADD: put 之后 revision 应该 +1
    #[tokio::test]
    async fn test_put_increase_revision() {
        let mut store = KvStore::new();
        assert_eq!(store.revision, 0);
        store.put("my.rpc/001", "10.0.0.1:8080", None).await;
        assert_eq!(store.revision, 1);
    }

    //SAVE: put 之后能 get 回来
    #[tokio::test]
    async fn test_put_stores_value() {
        let mut store = KvStore::new();
        store.put("my.rpc/001", "10.0.0.1:8080", None).await;
        let kv = store.get("my.rpc/001").await.unwrap();
        assert_eq!(kv.value, "10.0.0.1:8080");
    }

    //GET: 前缀查询只返回匹配的 key
    #[tokio::test]
    async fn test_range_by_prefix() {
        let mut store = KvStore::new();
        store.put("my.rpc/001", "10.0.0.1:8080", None).await;
        store.put("my.rpc/002", "10.0.0.2:8080", None).await;
        store.put("order.rpc/001", "10.0.0.3:8080", None).await;
        let result = store.range_prefix("my.rpc/").await;
        assert_eq!(result.len(), 2);
    }

    //DEL: delete 之后 get 返回 None
    #[tokio::test]
    async fn test_delete_removes_key() {
        let mut store = KvStore::new();
        store.put("my.rpc/001", "10.0.0.1:8080", None).await;
        store.delete("my.rpc/001").await;
        assert!(store.get("my.rpc/001").await.is_none());
    }

    //DEL: delete 之后 revision 也要 +1
    #[tokio::test]
    async fn test_delete_increases_revision() {
        let mut store = KvStore::new();
        store.put("my.rpc/001", "10.0.0.1:8080", None).await;
        let rev_before = store.revision;
        store.delete("my.rpc/001").await;
        assert_eq!(store.revision, rev_before + 1);
    }

    //新服务上线 → broadcast 发出 PUT 事件
    #[tokio::test]
    async fn test_put_broadcasts_event() {
        let mut store = KvStore::new();
        let mut rx = store.subscribe();
        store.put("my.rpc/001", "10.0.0.1:8080", None).await;
        let event = rx.recv().await.unwrap();
        assert!(matches!(event.event_type, EventType::Put));
        assert_eq!(event.kv.key, "my.rpc/001");
    }

    //服务下线 → broadcast 发出 DELETE 事件
    #[tokio::test]
    async fn test_delete_broadcasts_event() {
        let mut store = KvStore::new();
        store.put("my.rpc/001", "10.0.0.1:8080", None).await;
        let mut rx = store.subscribe();
        store.delete("my.rpc/001").await;
        let event = rx.recv().await.unwrap();
        assert!(matches!(event.event_type, EventType::Delete));
        assert_eq!(event.kv.key, "my.rpc/001");
    }
}
