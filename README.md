# service-discovery

用 Rust 实现的轻量级服务发现系统，HTTP API 兼容 go-zero 的服务发现语义，可替代 etcd 作为 go-zero 微服务的注册中心。

## 目标

重复造 go-zero 原生的服务发现轮子，核心对标 go-zero `discov` 包的行为：

- Key 格式兼容：`{service_name}/{lease_id}`
- Lease 机制：Grant / KeepAlive / Revoke
- Watch 推送：SSE 实时推送，对标 etcd Watch
- Prefix 查询：对标 etcd `WithPrefix()`
- Revision 机制：断线重连不漏事件

## 项目结构

```
src/
├── main.rs              # 入口，路由注册
├── store/
│   ├── mod.rs           # Store 共享状态（Arc<RwLock<>>）
│   ├── kv.rs            # KV 存储核心（BTreeMap + Revision + broadcast）
│   ├── lease.rs         # Lease 管理（Grant/KeepAlive/Revoke/过期清理）
│   └── evictor.rs       # 后台过期清理任务
└── api/
    ├── mod.rs
    ├── lease_handlers.rs # Lease 接口
    ├── kv_handlers.rs    # KV 接口
    ├── watch_handler.rs  # SSE Watch 接口
    └── error.rs          # 统一错误处理
```

## API

| 方法 | 路径 | 说明 | 对标 etcd |
|------|------|------|-----------|
| POST | `/api/v1/lease/grant` | 创建租约 | LeaseGrant |
| POST | `/api/v1/lease/keepalive` | 续约 | LeaseKeepAlive |
| POST | `/api/v1/lease/revoke` | 撤销租约 | LeaseRevoke |
| POST | `/api/v1/kv/put` | 写入 KV | Put |
| GET  | `/api/v1/kv/range` | 前缀/精确查询 | Range |
| POST | `/api/v1/kv/delete` | 删除 Key | DeleteRange |
| GET  | `/api/v1/watch` | SSE Watch | Watch |
| GET  | `/health` | 健康检查 | - |

## 启动

```bash
cargo run
# 监听 0.0.0.0:8500
```

## 测试方案

### 1. 健康检查

```bash
curl http://localhost:8500/health
# 期望: OK
```

### 2. 服务注册完整流程

```bash
# 第一步：创建租约
curl -X POST http://localhost:8500/api/v1/lease/grant \
  -H "Content-Type: application/json" \
  -d '{"ttl": 10}'
# 期望: {"id": 123456, "ttl": 10}

# 第二步：注册服务实例
curl -X POST http://localhost:8500/api/v1/kv/put \
  -H "Content-Type: application/json" \
  -d '{"key": "my.rpc/123456", "value": "192.168.1.10:8080", "lease_id": 123456}'
# 期望: {"revision": 1}

# 第三步：查询服务实例
curl "http://localhost:8500/api/v1/kv/range?prefix=my.rpc/"
# 期望: {"kvs": [...], "count": 1, "revision": 1}

# 第四步：续约
curl -X POST http://localhost:8500/api/v1/lease/keepalive \
  -H "Content-Type: application/json" \
  -d '{"id": 123456}'
# 期望: {"id": 123456, "ttl": 10}

# 第五步：撤销租约（服务下线）
curl -X POST http://localhost:8500/api/v1/lease/revoke \
  -H "Content-Type: application/json" \
  -d '{"id": 123456}'
# 期望: {"revoked_keys": ["my.rpc/123456"]}
```

### 3. Watch 实时推送测试

```bash
# 终端 1：建立 SSE 连接监听
curl -N "http://localhost:8500/api/v1/watch?prefix=my.rpc/"

# 终端 2：注册服务，观察终端 1 是否实时收到 PUT 事件
curl -X POST http://localhost:8500/api/v1/kv/put \
  -H "Content-Type: application/json" \
  -d '{"key": "my.rpc/999", "value": "192.168.1.11:8080", "lease_id": 0}'
```

### 4. Lease 过期自动清理测试

```bash
# 创建一个 TTL=3 的短租约
curl -X POST http://localhost:8500/api/v1/lease/grant \
  -H "Content-Type: application/json" \
  -d '{"ttl": 3}'

# 注册服务
curl -X POST http://localhost:8500/api/v1/kv/put \
  -H "Content-Type: application/json" \
  -d '{"key": "my.rpc/TTL_ID", "value": "192.168.1.10:8080", "lease_id": TTL_ID}'

# 等待 5 秒后查询，key 应该自动消失
sleep 5
curl "http://localhost:8500/api/v1/kv/range?prefix=my.rpc/"
# 期望: {"kvs": [], "count": 0, ...}
```

### 5. 单元测试

```bash
cargo test
```

## 基准测试

使用 [Criterion.rs](https://github.com/bheisler/criterion.rs) 进行基准测试，测试环境：Apple Silicon，单线程 Tokio runtime。

| 操作 | 数据规模 | 耗时 |
|------|----------|------|
| `kv_put` | 单次写入 | ~9.89 µs |
| `kv_get` | 单次读取 | ~9.81 µs |
| `kv_range_prefix` | 前缀查询 100 条 | ~5.46 µs |
| `kv_delete` | 单次删除 | ~9.85 µs |

```bash
cargo bench
# 详细 HTML 报告在 target/criterion/
```


## TODO

### Phase 1 - 单节点 MVP
- [x] KvStore 核心（BTreeMap + Revision + broadcast）
- [x] Lease 管理（Grant / KeepAlive / Revoke）
- [x] Lease 过期自动清理（evictor 后台任务）
- [x] HTTP API（Lease / KV / Watch SSE）
- [x] 单元测试（kv.rs / lease.rs）
- [ ] 接口集成测试
- [ ] Docker 打包
- [ ] 兼容ETCD作为存储选择

### Phase 2 - Rust 客户端 SDK
- [ ] HTTP Client 封装（reqwest）
- [ ] Publisher（服务注册 + 心跳 + 优雅退出）
- [ ] Subscriber（全量拉取 + SSE Watch + 本地缓存）
- [ ] 负载均衡（RoundRobin / Random）
- [ ] SDK 集成测试

### Phase 3 - go-zero 接入验证
- [ ] Go 侧 resolver.Builder 参考实现
- [ ] go-zero RPC Provider + Consumer 端到端联调

### Phase 4 - 持久化
- [ ] redb 集成（KV + Lease 持久化）
- [ ] 重启后从 redb 恢复状态

### Phase 5 - 高可用集群
- [ ] openraft 集成
- [ ] 3 节点集群部署测试
- [ ] 故障转移验证

## 与 etcd 操作映射

| etcd v3 | 本服务 HTTP API |
|---------|----------------|
| `LeaseGrant(ttl)` | `POST /api/v1/lease/grant` |
| `LeaseKeepAlive(id)` | `POST /api/v1/lease/keepalive` |
| `LeaseRevoke(id)` | `POST /api/v1/lease/revoke` |
| `Put(key, val, WithLease)` | `POST /api/v1/kv/put` |
| `Range(key, WithPrefix)` | `GET /api/v1/kv/range?prefix=` |
| `DeleteRange(key)` | `POST /api/v1/kv/delete` |
| `Watch(key, WithPrefix, WithRev)` | `GET /api/v1/watch?prefix=&revision=` |
