mod store;
mod api;

use axum::{Router, routing::{get, post}};
use store::Store;
use store::evictor::start_evictor;
use api::lease_handlers::{lease_grant, lease_keepalive, lease_revoke};
use api::kv_handlers::{kv_put, kv_range, kv_delete};
use api::watch_handler::watch;

#[tokio::main]
async fn main() {
    let store = Store::new();

    // 启动后台 Lease 过期清理任务
    start_evictor(store.kv.clone(), store.lease.clone());

    let app = Router::new()
        // Lease 接口，对标 etcd Lease 操作
        .route("/api/v1/lease/grant",     post(lease_grant))
        .route("/api/v1/lease/keepalive", post(lease_keepalive))
        .route("/api/v1/lease/revoke",    post(lease_revoke))
        // KV 接口，对标 etcd KV 操作
        .route("/api/v1/kv/put",          post(kv_put))
        .route("/api/v1/kv/range",        get(kv_range))
        .route("/api/v1/kv/delete",       post(kv_delete))
        // Watch SSE，对标 etcd Watch
        .route("/api/v1/watch",           get(watch))
        // 健康检查
        .route("/health",                 get(health))
        .with_state(store);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:8500").await.unwrap();
    println!("Discovery server listening on 0.0.0.0:8500");
    axum::serve(listener, app).await.unwrap();
}

async fn health() -> &'static str {
    "OK"
}
