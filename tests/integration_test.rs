use serde_json::{json, Value};

// 测试前需要先手动启动服务: cargo run
// 然后运行: cargo test --test integration_test

const BASE_URL: &str = "http://localhost:8500";

// 工具函数：创建 http 客户端
fn client() -> reqwest::Client {
    reqwest::Client::new()
}

// ── 健康检查 ──────────────────────────────────────────────────

#[tokio::test]
async fn test_health() {
    let resp = client()
        .get(format!("{}/health", BASE_URL))
        .send().await.unwrap();

    assert_eq!(resp.status(), 200);
}

// ── Lease 接口 ────────────────────────────────────────────────

#[tokio::test]
async fn test_lease_grant() {
    let resp = client()
        .post(format!("{}/api/v1/lease/grant", BASE_URL))
        .json(&json!({"ttl": 10}))
        .send().await.unwrap();

    assert_eq!(resp.status(), 200);

    let body: Value = resp.json().await.unwrap();
    assert!(body["id"].as_i64().unwrap() > 0);
    assert_eq!(body["ttl"], 10);
}

#[tokio::test]
async fn test_lease_keepalive() {
    // 先创建租约
    let grant_resp: Value = client()
        .post(format!("{}/api/v1/lease/grant", BASE_URL))
        .json(&json!({"ttl": 10}))
        .send().await.unwrap()
        .json().await.unwrap();

    let lease_id = grant_resp["id"].as_i64().unwrap();

    // 续约
    let resp = client()
        .post(format!("{}/api/v1/lease/keepalive", BASE_URL))
        .json(&json!({"id": lease_id}))
        .send().await.unwrap();

    assert_eq!(resp.status(), 200);

    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["id"], lease_id);
}

#[tokio::test]
async fn test_lease_keepalive_not_found() {
    // 续约不存在的 lease，应该返回 404
    let resp = client()
        .post(format!("{}/api/v1/lease/keepalive", BASE_URL))
        .json(&json!({"id": 999999}))
        .send().await.unwrap();

    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn test_lease_revoke() {
    // 创建租约
    let grant_resp: Value = client()
        .post(format!("{}/api/v1/lease/grant", BASE_URL))
        .json(&json!({"ttl": 10}))
        .send().await.unwrap()
        .json().await.unwrap();

    let lease_id = grant_resp["id"].as_i64().unwrap();

    // 注册 key
    client()
        .post(format!("{}/api/v1/kv/put", BASE_URL))
        .json(&json!({
            "key": format!("test.rpc/{}", lease_id),
            "value": "10.0.0.1:8080",
            "lease_id": lease_id
        }))
        .send().await.unwrap();

    // 撤销租约
    let resp: Value = client()
        .post(format!("{}/api/v1/lease/revoke", BASE_URL))
        .json(&json!({"id": lease_id}))
        .send().await.unwrap()
        .json().await.unwrap();

    // 被删除的 key 应该在 revoked_keys 里
    let revoked = resp["revoked_keys"].as_array().unwrap();
    assert_eq!(revoked.len(), 1);
    assert_eq!(revoked[0], format!("test.rpc/{}", lease_id));
}

// ── KV 接口 ───────────────────────────────────────────────────

#[tokio::test]
async fn test_kv_put_and_range() {
    // 创建租约
    let grant_resp: Value = client()
        .post(format!("{}/api/v1/lease/grant", BASE_URL))
        .json(&json!({"ttl": 30}))
        .send().await.unwrap()
        .json().await.unwrap();

    let lease_id = grant_resp["id"].as_i64().unwrap();
    let key = format!("integration.rpc/{}", lease_id);

    // 注册服务
    let put_resp: Value = client()
        .post(format!("{}/api/v1/kv/put", BASE_URL))
        .json(&json!({
            "key": key,
            "value": "10.0.0.1:9090",
            "lease_id": lease_id
        }))
        .send().await.unwrap()
        .json().await.unwrap();

    assert!(put_resp["revision"].as_i64().unwrap() > 0);

    // 前缀查询，能查到刚注册的服务
    let range_resp: Value = client()
        .get(format!("{}/api/v1/kv/range?prefix=integration.rpc/", BASE_URL))
        .send().await.unwrap()
        .json().await.unwrap();

    let count = range_resp["count"].as_i64().unwrap();
    assert!(count >= 1);

    // 清理：撤销租约
    client()
        .post(format!("{}/api/v1/lease/revoke", BASE_URL))
        .json(&json!({"id": lease_id}))
        .send().await.unwrap();
}

#[tokio::test]
async fn test_kv_delete() {
    // 写入一个不带 lease 的 key
    client()
        .post(format!("{}/api/v1/kv/put", BASE_URL))
        .json(&json!({
            "key": "delete.test/001",
            "value": "10.0.0.1:8080"
        }))
        .send().await.unwrap();

    // 删除
    let del_resp: Value = client()
        .post(format!("{}/api/v1/kv/delete", BASE_URL))
        .json(&json!({"key": "delete.test/001"}))
        .send().await.unwrap()
        .json().await.unwrap();

    assert_eq!(del_resp["deleted"], 1);
}

// ── 完整服务注册/发现流程 ─────────────────────────────────────

#[tokio::test]
async fn test_full_register_and_discover() {
    // 1. 创建租约
    let grant_resp: Value = client()
        .post(format!("{}/api/v1/lease/grant", BASE_URL))
        .json(&json!({"ttl": 30}))
        .send().await.unwrap()
        .json().await.unwrap();

    let lease_id = grant_resp["id"].as_i64().unwrap();

    // 2. 注册服务实例
    client()
        .post(format!("{}/api/v1/kv/put", BASE_URL))
        .json(&json!({
            "key": format!("order.rpc/{}", lease_id),
            "value": "192.168.1.10:8080",
            "lease_id": lease_id
        }))
        .send().await.unwrap();

    // 3. 查询服务实例
    let range_resp: Value = client()
        .get(format!("{}/api/v1/kv/range?prefix=order.rpc/", BASE_URL))
        .send().await.unwrap()
        .json().await.unwrap();

    let kvs = range_resp["kvs"].as_array().unwrap();
    assert!(kvs.len() >= 1);

    let found = kvs.iter().any(|kv| {
        kv["value"].as_str().unwrap() == "192.168.1.10:8080"
    });
    assert!(found, "注册的服务实例应该能被查到");

    // 4. 服务下线：撤销租约
    let revoke_resp: Value = client()
        .post(format!("{}/api/v1/lease/revoke", BASE_URL))
        .json(&json!({"id": lease_id}))
        .send().await.unwrap()
        .json().await.unwrap();

    assert!(!revoke_resp["revoked_keys"].as_array().unwrap().is_empty());

    // 5. 验证服务已下线
    let range_after: Value = client()
        .get(format!("{}/api/v1/kv/range?prefix=order.rpc/", BASE_URL))
        .send().await.unwrap()
        .json().await.unwrap();

    let found_after = range_after["kvs"].as_array().unwrap().iter().any(|kv| {
        kv["value"].as_str().unwrap() == "192.168.1.10:8080"
    });
    assert!(!found_after, "撤销租约后服务实例应该消失");
}
