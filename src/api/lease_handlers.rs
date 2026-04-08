use axum::{extract::State, Json};
use serde::{Deserialize, Serialize};
use crate::store::Store;
use crate::store::kv::LeaseID;
use crate::api::error::AppError;

// ── 请求/响应结构体 ──────────────────────────────────────────

#[derive(Deserialize)]
pub struct LeaseGrantRequest {
    pub ttl: i64,
}

#[derive(Serialize)]
pub struct LeaseGrantResponse {
    pub id: LeaseID,
    pub ttl: i64,
}

#[derive(Deserialize)]
pub struct LeaseKeepAliveRequest {
    pub id: LeaseID,
}

#[derive(Serialize)]
pub struct LeaseKeepAliveResponse {
    pub id: LeaseID,
    pub ttl: i64,
}

#[derive(Deserialize)]
pub struct LeaseRevokeRequest {
    pub id: LeaseID,
}

#[derive(Serialize)]
pub struct LeaseRevokeResponse {
    pub revoked_keys: Vec<String>,
}

// ── handlers ─────────────────────────────────────────────────

// 对标 etcd LeaseGrant(ttl)
pub async fn lease_grant(
    State(store): State<Store>,
    Json(req): Json<LeaseGrantRequest>,
) -> Json<LeaseGrantResponse> {
    let mut lease = store.lease.write().await;
    let id = lease.grant(req.ttl);
    Json(LeaseGrantResponse { id, ttl: req.ttl })
}

// 对标 etcd LeaseKeepAlive(id)
pub async fn lease_keepalive(
    State(store): State<Store>,
    Json(req): Json<LeaseKeepAliveRequest>,
) -> Result<Json<LeaseKeepAliveResponse>, AppError> {
    let mut lease = store.lease.write().await;
    if !lease.keepalive(req.id) {
        return Err(AppError::LeaseNotFound);
    }
    let ttl = lease.get_ttl(req.id).unwrap_or(0);
    Ok(Json(LeaseKeepAliveResponse { id: req.id, ttl }))
}

// 对标 etcd LeaseRevoke(id)
pub async fn lease_revoke(
    State(store): State<Store>,
    Json(req): Json<LeaseRevokeRequest>,
) -> Json<LeaseRevokeResponse> {
    let mut kv = store.kv.write().await;
    let mut lease = store.lease.write().await;
    let revoked_keys = lease.revoke(req.id, &mut kv).await;
    Json(LeaseRevokeResponse { revoked_keys })
}
