use axum::extract::{Query, State};
use axum::Json;
use serde::{Deserialize, Serialize};
use crate::store::Store;
use crate::store::kv::{KeyValue, LeaseID, Revision};

// 对标 etcd Put(key, val, WithLease)
#[derive(Deserialize)]
pub struct PutRequest {
    pub key: String,           // 格式: {service_name}/{lease_id}
    pub value: String,         // 格式: {ip}:{port}
    pub lease_id: Option<LeaseID>,
}

#[derive(Serialize)]
pub struct PutResponse {
    pub revision: Revision,
}

// 对标 etcd Range(key, WithPrefix())
#[derive(Deserialize)]
pub struct RangeQuery {
    pub prefix: Option<String>, // 前缀查询: my.rpc/
    pub key: Option<String>,    // 精确查询: my.rpc/001
}

#[derive(Serialize)]
pub struct RangeResponse {
    pub kvs: Vec<KeyValue>,
    pub count: usize,
    pub revision: Revision,
}

// 对标 etcd DeleteRange(key)
#[derive(Deserialize)]
pub struct DeleteRequest {
    pub key: String,
}

#[derive(Serialize)]
pub struct DeleteResponse {
    pub deleted: i64,
    pub revision: Revision,
}

// ── handlers ─────────────────────────────────────────────────

// 对标 etcd Put(key, val, WithLease)
// go-zero Publisher 注册服务实例时调用
pub async fn kv_put(
    State(store): State<Store>,
    Json(req): Json<PutRequest>,
) -> Json<PutResponse> {
    let mut kv = store.kv.write().await;
    let revision = kv.put(&req.key, &req.value, req.lease_id).await;
    Json(PutResponse { revision })
}

// 对标 etcd Range(key, WithPrefix())
// go-zero Subscriber 启动时拉取初始实例列表
pub async fn kv_range(
    State(store): State<Store>,
    Query(query): Query<RangeQuery>,
) -> Json<RangeResponse> {
    let kv = store.kv.read().await;
    let (kvs, revision) = if let Some(prefix) = &query.prefix {
        let kvs = kv.range_prefix(prefix).await;
        let revision = kv.revision;
        (kvs, revision)
    } else if let Some(key) = &query.key {
        let kvs = kv.get(key).await.into_iter().collect();
        let revision = kv.revision;
        (kvs, revision)
    } else {
        (vec![], kv.revision)
    };

    let count = kvs.len();
    Json(RangeResponse { kvs, count, revision })
}

// 对标 etcd DeleteRange(key)
// go-zero Publisher 主动下线时调用
pub async fn kv_delete(
    State(store): State<Store>,
    Json(req): Json<DeleteRequest>,
) -> Json<DeleteResponse> {
    let mut kv = store.kv.write().await;
    let (deleted, revision) = if kv.delete(&req.key).await.is_some() {
        (1, kv.revision)
    } else {
        (0, kv.revision)
    };
    Json(DeleteResponse { deleted, revision })
}
