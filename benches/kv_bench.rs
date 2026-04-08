use criterion::{criterion_group, criterion_main, Criterion};
use service_discovery::store::kv::KvStore;

fn bench_kv_put(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    c.bench_function("kv_put", |b| {
        b.iter(|| {
            rt.block_on(async {
                let mut store = KvStore::new();
                store.put("my.rpc/001", "10.0.0.1:8080", None).await;
            })
        })
    });
}

fn bench_kv_get(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    c.bench_function("kv_get", |b| {
        b.iter(|| {
            rt.block_on(async {
                let mut store = KvStore::new();
                store.put("my.rpc/001", "10.0.0.1:8080", None).await;
                store.get("my.rpc/001").await;
            })
        })
    });
}

fn bench_kv_range_prefix(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();

    // 预先插入 100 个实例
    let store = rt.block_on(async {
        let mut s = KvStore::new();
        for i in 0..100 {
            s.put(&format!("my.rpc/{:03}", i), "10.0.0.1:8080", None).await;
        }
        s
    });

    c.bench_function("kv_range_prefix_100", |b| {
        b.iter(|| {
            rt.block_on(async {
                store.range_prefix("my.rpc/").await;
            })
        })
    });
}

fn bench_kv_delete(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    c.bench_function("kv_delete", |b| {
        b.iter(|| {
            rt.block_on(async {
                let mut store = KvStore::new();
                store.put("my.rpc/001", "10.0.0.1:8080", None).await;
                store.delete("my.rpc/001").await;
            })
        })
    });
}

criterion_group!(benches, bench_kv_put, bench_kv_get, bench_kv_range_prefix, bench_kv_delete);
criterion_main!(benches);
